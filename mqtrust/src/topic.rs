use mqtt_core::{
    err::server::ServerError,
    qos::QosLevel,
    topic::{TopicName, TopicSubscription},
    v4::PublishPacket,
    Encode,
};
use std::{
    collections::{hash_map, HashMap},
    sync::Arc,
};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::broadcast,
};

use crate::{
    router::{Mailbox, Subscriptions},
    session::ActiveSession,
};

#[derive(Debug)]
pub struct ServerTopics {
    topics: HashMap<TopicName, ServerTopic>,
    max_qos: QosLevel,
    max_queued_messages: usize,
}

impl ServerTopics {
    /// max_queued_messages: maximum number of messages to be stored in a queue for a given topic.
    /// If the broker-client connection does not reach the message before the queue size is reached,
    /// the message is lost.
    pub fn new(max_queued_messages: usize, max_qos: QosLevel) -> Self {
        Self {
            topics: HashMap::new(),
            max_queued_messages,
            max_qos,
        }
    }

    /// Creates a new topic from a given TopicName. String representation of topics is folder-like, i.e. "some/descriptor/for/topic"
    pub fn create_topic(&mut self, topic_name: TopicName) {
        self.topics.insert(
            topic_name,
            ServerTopic::new(self.max_queued_messages, self.max_qos),
        );
    }

    /// Reserves a new retained message for the topic contained in the packet.
    ///
    /// Retained messages are reserved to one per topic. A new retained message entry will replace the old message. Retained messages are published
    /// to currently subscribed clients and will be retained for future subscribers to receive.
    pub fn retain_message(&mut self, packet: PublishPacket) {
        let topic_name = packet.topic().clone();

        if let Some(topic) = self.topic_mut(&topic_name) {
            topic.retain_message(packet);
        } else {
            self.create_topic(topic_name.clone());
            let topic = self.topic_mut(&topic_name).unwrap();
            topic.retain_message(packet);
        }
    }

    /// obtain a mutable topic from the broker's stored topics.
    pub fn topic_mut(&mut self, topic_name: &TopicName) -> Option<&mut ServerTopic> {
        self.topics.get_mut(topic_name)
    }

    pub fn iter(&self) -> hash_map::Iter<'_, TopicName, ServerTopic> {
        self.topics.iter()
    }
}

#[derive(Debug, Clone)]
pub struct ServerTopic {
    channel: broadcast::Sender<Arc<PublishPacket>>,
    retained_message: Option<PublishPacket>,
    max_qos: QosLevel,
}

impl ServerTopic {
    pub fn new(size: usize, max_qos: QosLevel) -> Self {
        Self {
            channel: broadcast::Sender::new(size),
            retained_message: None,
            max_qos,
        }
    }

    pub fn get_retained_message(&self) -> Option<&PublishPacket> {
        self.retained_message.as_ref()
    }

    pub fn retain_message(&mut self, packet: PublishPacket) {
        if packet.payload().is_empty() {
            self.retained_message = None;
        } else {
            self.retained_message = Some(packet);
        }
    }

    pub fn channel(&self) -> &broadcast::Sender<Arc<PublishPacket>> {
        &self.channel
    }

    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Arc<PublishPacket>> {
        self.channel.subscribe()
    }

    pub fn max_qos(&self) -> QosLevel {
        self.max_qos
    }
}

/// Subscribe to a topic.
///
/// This function forwards any retained messages that the server holds for that topic,
///
/// ## Returns
///
/// True if the client was successfully subscribed, false otherwise.
/// 'success' is defined as the there is an associated topic for the filter,
/// AND the client has the proper priviledges to access a topic inside the filter.
///
/// Because a client will be returned a success if even one topic matches a wildcard filter,
/// care should be taken to ensure that whitelists are not configured to
/// returned success on such patterns.
///
/// ## Error
///
/// It will error if the retained messages cannot be written to the stream
// TODO: authorization for topics.
// TODO: binary search for left most valid, then recurse through remaining slice with another binary search.
pub async fn subscribe_to_topic_filter<S: AsyncWrite + Unpin>(
    stream: &mut S,
    topics: hash_map::Iter<'_, TopicName, ServerTopic>,
    session: &mut ActiveSession,
    subscriptions: &mut Subscriptions,
    sub_req: &TopicSubscription,
) -> Result<bool, ServerError> {
    let mut sub_allowed = false;

    for (topic_name, topic) in topics {
        if topic_name == sub_req.filter() {
            sub_allowed = true;
            // We can upgrade the Client's QoS for the retained messages on subscribe, see MQTT V3.1.1 documentation.
            //
            // The QoS of Payload Messages sent in response to a Subscription MUST be the minimum of the QoS of the originally
            // published message and the maximum QoS granted by the Server. The server is permitted to send duplicate copies of
            // a message to a subscriber in the case where the original message was published with QoS 1 and the maximum QoS
            // granted was QoS 0 [MQTT-3.8.4-6].
            if let Some(retained_message) = topic.get_retained_message() {
                let packet = session.origin(&Arc::new(retained_message.clone()));
                stream.write_all(&packet.encode()?).await?;
            }

            let receiver = topic.subscribe();
            let mailbox = Mailbox::new(
                topic_name.clone(),
                receiver,
                sub_req.qos().min(topic.max_qos()),
            );

            subscriptions.add(mailbox);
        }
    }
    Ok(sub_allowed)
}
