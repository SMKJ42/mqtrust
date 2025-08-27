use core::net::Ipv4Addr;

use std::{fs::File, io::Read, net::IpAddr, path::Path};

use log::LevelFilter;
use mqtt_core::qos::QosLevel;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, Default)]
pub struct MqttConfig {
    pub connection: Connection,
    pub client: Client,
    pub logger: Logger,
    pub broker: Broker,
}

impl TryFrom<&Path> for MqttConfig {
    type Error = toml::de::Error;
    fn try_from(value: &Path) -> Result<Self, toml::de::Error> {
        let mut file = match File::open(value) {
            Ok(file) => file,
            Err(err) => {
                log::warn!(
                    "Could not load file: {} to initialize the configuration.",
                    value.to_str().unwrap_or("")
                );
                log::error!("{err}");
                return Ok(MqttConfig::default());
            }
        };

        let mut buf = String::new();
        if let Err(err) = file.read_to_string(&mut buf) {
            log::warn!("Could not read file {}", value.to_str().unwrap_or(""));
            log::error!("{err}");
        }

        let config: MqttConfig = toml::from_str(&buf)?;

        // warn for invalid port configurations.
        if config.connection.tls {
            if config.connection.port == 1883 {
                log::warn!("Creating TLS connection on port 1883. This port is reserved for Plaintext MQTT connections.");
            }
        } else if config.connection.port == 8883 {
            log::warn!("Creating Plaintext connection on port 8883. This port is reserved for TLS MQTT connections.");
        }

        // warn for sending plaintext credentials.
        if config.client.authenticate && !config.connection.tls {
            log::warn!("Requiring client to send credentials in the clear. Please change the configuration if this is not intended.")
        }

        Ok(config)
    }
}

#[derive(Deserialize, Serialize)]
pub struct Connection {
    #[serde(default = "default_false")]
    tls: bool,
    #[serde(default = "default_ip")]
    ip: IpAddr,
    #[serde(default = "default_port")]
    port: u16,
    #[serde(default = "default_db_conn")]
    db_connection: String,
}

impl Default for Connection {
    fn default() -> Self {
        Self {
            tls: default_false(),
            ip: default_ip(),
            port: default_port(),
            db_connection: default_db_conn(),
        }
    }
}

impl Connection {
    /// Returns <ip>:<port>
    pub fn addr(&self) -> String {
        self.ip.to_string() + ":" + &self.port.to_string()
    }

    pub fn tls_enabled(&self) -> bool {
        self.tls
    }

    pub fn user_db_connection(&self) -> &str {
        &self.db_connection
    }
}

#[derive(Deserialize, Serialize)]
pub struct Client {
    #[serde(default = "default_false")]
    authenticate: bool,
}

impl Default for Client {
    fn default() -> Self {
        Self {
            authenticate: default_false(),
        }
    }
}

impl Client {
    pub fn require_auth(&self) -> bool {
        self.authenticate
    }
}

#[derive(Deserialize, Serialize)]
pub struct Logger {
    #[serde(default = "default_true")]
    console: bool,
    #[serde(default = "default_log_level")]
    level: LevelFilter,
}

impl Default for Logger {
    fn default() -> Self {
        Self {
            console: default_true(),
            level: default_log_level(),
        }
    }
}

impl Logger {
    pub fn should_console_log(&self) -> bool {
        self.console
    }

    pub fn level(&self) -> log::LevelFilter {
        self.level
    }
}

#[derive(Deserialize, Serialize)]
pub struct Broker {
    #[serde(default = "default_queue_size")]
    max_queued_messages: usize,
    #[serde(default = "max_qos")]
    max_qos: QosLevel,
}

impl Default for Broker {
    fn default() -> Self {
        Self {
            max_queued_messages: default_queue_size(),
            max_qos: max_qos(),
        }
    }
}

impl Broker {
    pub fn max_queued_messages(&self) -> usize {
        self.max_queued_messages
    }

    pub fn max_qos(&self) -> QosLevel {
        self.max_qos
    }
}

fn default_false() -> bool {
    false
}

fn default_true() -> bool {
    true
}

fn default_ip() -> IpAddr {
    IpAddr::from(Ipv4Addr::new(0, 0, 0, 0))
}

fn default_port() -> u16 {
    1883
}

fn default_db_conn() -> String {
    "user.db".to_string()
}

fn default_log_level() -> LevelFilter {
    LevelFilter::Trace
}

fn default_queue_size() -> usize {
    128
}

fn max_qos() -> QosLevel {
    QosLevel::ExactlyOnce
}
