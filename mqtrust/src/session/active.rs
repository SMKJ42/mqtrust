use bytes::{BufMut, BytesMut};

use mqtt_core::err::server::ServerError;
use mqtt_core::id::{IdGenType, IdGenerator};
use mqtt_core::msg_assurance::sender::{AtLeastOnceList, ExactlyOnceList};
use mqtt_core::qos::QosLevel;
use mqtt_core::topic::TopicFilter;
use mqtt_core::v4::{
    ConnectPacket, MqttPacket, PubAckPacket, PubRecPacket, PubRelPacket, PublishPacket, Will,
};
use mqtt_core::{Encode, MqttVersion};
use sheesh::session::Session as AuthSession;

use std::{sync::Arc, time::Instant};

use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::session::disconnected::DisconnectedSession;
use crate::session::{AtLeastOnceListType, ConnectionType, ExactlyOnceListType};

#[derive(Debug, Clone)]
pub struct ActiveSession {
    pub(crate) client_id: String,
    pub(crate) auth_session: Option<AuthSession>,
    pub(crate) conn_t: ConnectionType,
    pub(crate) version: MqttVersion,
    pub(crate) will: Option<Will>,
    pub(crate) keep_alive: u64,
    pub(crate) last_read: Instant,
    pub(crate) topic_filters: Vec<TopicFilter>,
    pub(crate) qos1_packets: AtLeastOnceListType,
    pub(crate) qos2_packets: ExactlyOnceListType,
    pub(crate) id_gen: IdGenerator,
}

impl ActiveSession {
    pub fn new(packet: ConnectPacket, auth_session: Option<AuthSession>) -> Self {
        Self {
            client_id: packet.client_id().to_string(),
            auth_session,
            conn_t: ConnectionType::Tcp,
            version: packet.version(),
            will: packet.will,
            keep_alive: packet.keep_alive.into(),
            last_read: Instant::now(),
            topic_filters: vec![],
            qos1_packets: AtLeastOnceList::default(),
            qos2_packets: ExactlyOnceList::default(),
            id_gen: IdGenerator::new(IdGenType::Broker),
        }
    }

    pub fn will(&self) -> &Option<Will> {
        &self.will
    }

    pub fn update_last_read(&mut self) {
        self.last_read = Instant::now();
    }

    pub fn timed_out(&self) -> bool {
        self.last_read.elapsed().as_secs() > self.keep_alive
    }

    /// Returns true if the connection type is a stateless connection where packet retries are not handled by the internal protocol
    pub fn should_retry_packets(&self) -> bool {
        match self.conn_t {
            ConnectionType::Tcp => false,
        }
    }

    pub async fn retry_packets<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
    ) -> Result<(), ServerError> {
        let mut buf = BytesMut::new();

        for packet in self.qos1_packets.iter_mut() {
            if packet.should_retry() {
                if let Some(retry_packet) = packet.get_retry_packet() {
                    match retry_packet {
                        MqttPacket::Publish(mut packet) => {
                            // indicate to the client that this is a re-transmission.
                            packet.set_dup(true);
                            buf.put_slice(&packet.encode()?);
                        }
                        _ => {
                            buf.put_slice(&retry_packet.encode()?);
                        }
                    }
                    packet.update_retry_duration();
                }
            }
        }

        for packet in self.qos2_packets.iter_mut() {
            if packet.should_retry() {
                if let Some(retry_packet) = packet.get_retry_packet() {
                    buf.put_slice(&retry_packet.encode()?);
                    packet.update_retry_duration();
                }
            }
        }

        if !buf.is_empty() {
            stream.write_all(&buf).await?;
        }

        Ok(())
    }

    pub fn clean_session(&mut self) {
        const CLEAN_MAX: usize = u16::MAX as usize / (2_i32).pow(4) as usize;

        if self.qos1_packets.len() > CLEAN_MAX {
            let ids = self.qos1_packets.clean();
            for id in ids {
                self.id_gen.free_id(id);
            }
        }
        if self.qos2_packets.len() > CLEAN_MAX {
            let ids = self.qos2_packets.clean();
            for id in ids {
                self.id_gen.free_id(id);
            }
        }
    }

    pub fn ack(&mut self, packet_id: u16) -> PubAckPacket {
        self.qos1_packets.acknowledge(packet_id);
        PubAckPacket::new(packet_id)
    }

    pub fn next_id(&mut self) -> Option<u16> {
        self.id_gen.next_id()
    }

    pub fn origin(&mut self, packet: &Arc<PublishPacket>) -> PublishPacket {
        let new_id = self.next_id();
        match packet.qos() {
            QosLevel::AtMostOnce => (**packet).clone(),
            QosLevel::AtLeastOnce => self.qos1_packets.origin(packet.clone(), new_id.unwrap()),
            QosLevel::ExactlyOnce => self.qos2_packets.origin(packet.clone(), new_id.unwrap()),
        }
    }

    pub fn publish(&mut self, packet: PublishPacket) -> Option<PubRecPacket> {
        let id = packet.id().unwrap();
        self.qos2_packets.publish(packet, id)
    }

    pub fn rec(&mut self, packet_id: u16) -> Option<PubRelPacket> {
        self.qos2_packets.receive(packet_id)
    }

    pub fn rel(&mut self, packet_id: u16) -> Option<Arc<PublishPacket>> {
        self.qos2_packets.release(packet_id)
    }

    pub fn comp(&mut self, packet_id: u16) {
        self.qos2_packets.complete(packet_id);
    }
}

// TODO:
// Okay... this type signature is disgusting...
impl From<(DisconnectedSession, ConnectPacket)> for ActiveSession {
    fn from((dc_session, packet): (DisconnectedSession, ConnectPacket)) -> Self {
        let mut id_gen = IdGenerator::new(IdGenType::Broker);

        for packet in dc_session.qos1_packets.iter() {
            id_gen.register(packet.id());
        }

        for packet in dc_session.qos2_packets.iter() {
            id_gen.register(packet.id());
        }

        Self {
            client_id: packet.client_id.to_owned(),
            auth_session: dc_session.auth_session,
            version: dc_session.version,
            conn_t: dc_session.conn_t,
            will: packet.will.to_owned(),
            keep_alive: packet.keep_alive.into(),
            last_read: Instant::now(),
            topic_filters: dc_session.topic_filters.clone(),
            id_gen,
            qos1_packets: dc_session.qos1_packets,
            qos2_packets: dc_session.qos2_packets,
        }
    }
}
