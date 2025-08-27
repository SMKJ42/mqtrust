use mqtt_core::topic::TopicFilter;
use mqtt_core::v4::ConnectPacket;
use mqtt_core::MqttVersion;

use sheesh::session::Session as AuthSession;

use std::{collections::HashMap, time::Instant};

use crate::session::active::ActiveSession;
use crate::session::{AtLeastOnceListType, ConnectionType, ExactlyOnceListType};

/// This structure is used to save connection state after a disconnection where the connection is established
/// with the clean_session bitflag set to false.
#[derive(Clone)]
pub struct DisconnectedSession {
    pub(crate) client_id: String,
    pub(crate) auth_session: Option<AuthSession>,
    pub(crate) version: MqttVersion,
    pub(crate) conn_t: ConnectionType,
    pub(crate) keep_alive: u64,
    pub(crate) last_read: Instant,
    pub(crate) qos1_packets: AtLeastOnceListType,
    pub(crate) qos2_packets: ExactlyOnceListType,
    pub(crate) topic_filters: Vec<TopicFilter>,
}

impl PartialEq for DisconnectedSession {
    fn eq(&self, other: &Self) -> bool {
        self.client_id == other.client_id
    }
}

impl DisconnectedSession {
    pub fn expired(&self) -> bool {
        // setting the keep_alive value to zero has the effect of disabling session expiry.
        if self.keep_alive == 0 {
            return false;
        }

        self.last_read.elapsed().as_secs() > self.keep_alive
    }

    pub fn client_id(&self) -> &'_ str {
        self.client_id.as_str()
    }

    pub fn into_active(self, packet: ConnectPacket) -> ActiveSession {
        ActiveSession::from((self, packet))
    }
}

pub struct DisconnectedSessions {
    dc_sessions: HashMap<String, DisconnectedSession>,
}

impl DisconnectedSessions {
    pub fn new() -> Self {
        Self {
            dc_sessions: HashMap::new(),
        }
    }

    pub fn clean_expired(&mut self) {
        let expired = self.find_sessions(|x| x.expired());

        for client_id in expired {
            self.dc_sessions.remove(&client_id);
        }
    }

    /// Returns the session keys where Fn() evaluates to true.
    pub fn find_sessions(&self, cb: impl Fn(&DisconnectedSession) -> bool) -> Vec<String> {
        let mut out = vec![];

        for (client_id, session) in self.dc_sessions.iter() {
            if cb(session) {
                out.push(client_id.clone());
            }
        }
        out
    }

    pub fn add_session(&mut self, session: DisconnectedSession) {
        let client_id = session.client_id().to_string();
        self.dc_sessions.insert(client_id, session);
    }

    pub fn remove_session(&mut self, id: &str) -> Option<DisconnectedSession> {
        self.dc_sessions.remove(id)
    }
}

impl From<ActiveSession> for DisconnectedSession {
    fn from(value: ActiveSession) -> Self {
        Self {
            client_id: value.client_id,
            auth_session: value.auth_session,
            conn_t: value.conn_t,
            version: value.version,
            keep_alive: value.keep_alive,
            last_read: value.last_read,
            qos1_packets: value.qos1_packets,
            qos2_packets: value.qos2_packets,
            topic_filters: value.topic_filters,
        }
    }
}
