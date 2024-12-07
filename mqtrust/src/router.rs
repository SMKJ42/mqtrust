use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};

use mqtt_core::{
    qos::QosLevel,
    topic::{TopicFilter, TopicName},
    v4::PublishPacket,
};
use tokio::sync::broadcast::{error::TryRecvError, Receiver};

use mqtt_core::err::server::{self, ServerError};

#[derive(Debug)]
pub struct Subscriptions(Vec<Mailbox>);

impl Subscriptions {
    pub fn new() -> Self {
        Self(vec![])
    }

    pub fn add(&mut self, mailbox: Mailbox) {
        if !self.0.contains(&mailbox) {
            self.0.push(mailbox);
        }
    }

    pub fn remove(&mut self, filter: &TopicFilter) {
        while let Some(idx) = self.0.iter().position(|mail| mail.topic() == filter) {
            self.0.remove(idx);
        }
    }
}

impl Deref for Subscriptions {
    type Target = Vec<Mailbox>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for Subscriptions {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Debug)]
pub struct Mailbox {
    topic: TopicName,
    receiver: Receiver<Arc<PublishPacket>>,
    qos_level: QosLevel,
}

impl Mailbox {
    pub fn new(
        topic: TopicName,
        // TODO: Fthis currently loses packets if the client does not acknowledge the packet in time. This should not happen.
        receiver: Receiver<Arc<PublishPacket>>,
        qos_level: QosLevel,
    ) -> Self {
        Self {
            topic,
            receiver,
            qos_level,
        }
    }

    pub fn recv(&mut self) -> Result<Option<Arc<PublishPacket>>, ServerError> {
        match self.receiver.try_recv() {
            Ok(packet) => Ok(Some(packet)),
            Err(err) => match err {
                TryRecvError::Closed => Err(ServerError::new(
                    server::ErrorKind::BroadcastError,
                    String::from("Server Broadcast closed. You've encountered a bug. Please report this issue on GitHub."),
                )),
                TryRecvError::Empty => {
                    Ok(None)
                }
                TryRecvError::Lagged(val) => {
                    Err(ServerError::new(server::ErrorKind::FullMailbox(val),
                    format!("Server could not forward broadcast messages in time, dropping {val} messages.")))
                }
            },
        }
    }

    pub fn qos(&self) -> QosLevel {
        self.qos_level
    }

    pub fn topic(&self) -> &TopicName {
        &self.topic
    }
}

impl PartialEq for Mailbox {
    fn eq(&self, other: &Self) -> bool {
        self.topic == other.topic
    }
}
