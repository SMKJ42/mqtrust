use std::path::PathBuf;

use crate::{broker::MqttBroker, init::MqttEnv};

mod broker;
pub(crate) mod config;
pub(crate) mod init;
pub(crate) mod logger;
pub(crate) mod router;
pub(crate) mod session;
pub(crate) mod topic;

#[tokio::main]
async fn main() {
    let config_path = PathBuf::from("config.toml");
    let env = MqttEnv::new(&config_path).init();

    let server = MqttBroker::new(env.config());
    server.start().await;
}
