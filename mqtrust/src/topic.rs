use mqtt_core::{
    err::server::ServerError,
    qos::QosLevel,
    topic::{TopicName, TopicSubscription},
    v4::PublishPacket,
    Encode,
};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::{broadcast, RwLock},
};

use crate::{
    router::{Mailbox, Subscriptions},
    session::active::ActiveSession,
};

#[derive(Debug)]
pub struct ServerTopics {
    topics: Arc<RwLock<ServerTopicMap>>,
}

impl ServerTopics {
    pub fn new(max_queued_messages: usize, max_qos: QosLevel) -> Self {
        Self {
            topics: Arc::new(RwLock::new(ServerTopicMap::new(
                max_queued_messages,
                max_qos,
            ))),
        }
    }

    pub async fn retain_message(&self, packet: PublishPacket) {
        let mut topics = self.topics.write().await;
        topics.retain_message(packet);
    }

    pub async fn publish_to_topic(&self, topic: &TopicName, packet: Arc<PublishPacket>) {
        let mut topics = self.topics.write().await;
        topics.publish_to_topic(topic, packet).await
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
        &self,
        stream: &mut S,
        session: &mut ActiveSession,
        subscriptions: &mut Subscriptions,
        sub_req: &TopicSubscription,
    ) -> Result<bool, ServerError> {
        self.topics
            .write()
            .await
            .subscribe_to_topic_filter(stream, session, subscriptions, sub_req)
            .await
    }
}

#[derive(Debug)]
struct ServerTopicMap {
    topics: HashMap<TopicName, ServerTopic>,
    max_qos: QosLevel,
    max_queued_messages: usize,
}

impl ServerTopicMap {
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

    /// max_queued_messages: maximum number of messages to be stored in a queue for a given topic.
    /// If the broker-client connection does not reach the message before the queue size is reached,
    /// the message is lost.
    ///
    /// Sends  to the broadcast channel for the given TopicName.
    ///
    /// ## Error result
    ///
    /// Attempts to send a value to all active [Receiver] handles, returning it back if it could not be sent.
    ///
    /// A successful send occurs when there is at least one active [Receiver] handle.
    /// An unsuccessful send would be one where all associated [Receiver] handles have already been dropped.
    /// If we encounter an error, it is intended that we ignore the error.
    async fn publish_to_topic(&mut self, topic: &TopicName, packet: Arc<PublishPacket>) {
        match self.topic_mut(topic) {
            Some(topic) => {
                // only fails when there are no receivers to be written to.
                // This is inteded behavior, so ignore the error and do not propogate.
                let _ = topic.channel().send(packet);
            }
            None => {
                self.create_topic(packet.topic().clone());
            }
        }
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
        &self,
        stream: &mut S,
        session: &mut ActiveSession,
        subscriptions: &mut Subscriptions,
        sub_req: &TopicSubscription,
    ) -> Result<bool, ServerError> {
        let mut sub_allowed = false;

        for (topic_name, topic) in self.topics.iter() {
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

    /// obtain a mutable topic from the broker's stored topics.
    pub fn topic_mut(&mut self, topic_name: &TopicName) -> Option<&mut ServerTopic> {
        self.topics.get_mut(topic_name)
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
