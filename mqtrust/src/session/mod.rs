pub mod active;
pub mod auth;
pub mod disconnected;

use mqtt_core::msg_assurance::sender::{AtLeastOnceList, ExactlyOnceList};
use mqtt_core::msg_assurance::ExponentialBackoff;
use mqtt_core::v4::PublishPacket;
use std::{sync::Arc, time::Instant};

pub type AtLeastOnceListType = AtLeastOnceList<Arc<PublishPacket>, Instant, ExponentialBackoff>;
pub type ExactlyOnceListType = ExactlyOnceList<Arc<PublishPacket>, Instant, ExponentialBackoff>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ConnectionType {
    Tcp,
}
