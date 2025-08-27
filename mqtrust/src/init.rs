use std::{
    fs::{self},
    path::Path,
};

use crate::{config::MqttConfig, logger::BrokerLogger};

pub struct MqttEnv {
    config: MqttConfig,
}

impl MqttEnv {
    pub fn init(self) -> Self {
        BrokerLogger::new(&self.config)
            .init(self.config.logger.level())
            .unwrap();

        self
    }

    pub fn new(config_path: &Path) -> Self {
        match fs::exists(config_path) {
            Ok(_true) => {
                if _true {
                } else {
                    init_config();
                }
            }
            Err(err) => {
                panic!("Could not check for config file's existance, {err}");
            }
        }

        let config = MqttConfig::try_from(config_path).unwrap();

        Self { config }
    }

    // I dont like that this function takes ownership and moves it to the config. However, after the env is initialized, all we SHOULD need is the config.
    pub fn config(self) -> MqttConfig {
        self.config
    }
}

const CONFIG_PATH: &str = "config.toml";

pub fn init_config() {
    let config_path = Path::new(CONFIG_PATH);
    if !config_path.exists() {
        let config_content = toml::to_string_pretty(&MqttConfig::default()).unwrap();
        fs::write(CONFIG_PATH, config_content).expect("Could not create config file");
        log::info!("Initialized new config file.")
    }
}
