use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
};

use colored::*;
use log::{Level, LevelFilter, Metadata, Record, SetLoggerError};
use time::{format_description::FormatItem, OffsetDateTime};

use crate::config::MqttConfig;

pub struct BrokerLogger {
    path: PathBuf,
    should_console_log: bool,
}

const TIMESTAMP_FORMAT_UTC: &[FormatItem] = time::macros::format_description!(
    "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
);

impl log::Log for BrokerLogger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        metadata.level() <= Level::Info
    }

    fn log(&self, record: &Record) {
        // TODO: figure out how to get the color strings to be held in a variable evaluated at compile time.
        if self.enabled(record.metadata()) {
            let timestamp = OffsetDateTime::now_utc()
                .format(TIMESTAMP_FORMAT_UTC)
                .expect("Logger could not format the UTC time. It is likely that your system does not support UTC.");

            if self.should_console_log {
                self.log_console(record, &timestamp);
            }

            self.log_file(record, &timestamp);
        }
    }

    fn flush(&self) {}
}

fn colorized_level(record: &Record) -> String {
    match record.level() {
        Level::Error => format!("{:<5}", record.level().to_string())
            .red()
            .to_string(),
        Level::Warn => format!("{:<5}", record.level().to_string())
            .yellow()
            .to_string(),
        Level::Info => format!("{:<5}", record.level().to_string())
            .cyan()
            .to_string(),
        Level::Debug => format!("{:<5}", record.level().to_string())
            .purple()
            .to_string(),
        Level::Trace => format!("{:<5}", record.level().to_string())
            .normal()
            .to_string(),
    }
}

impl BrokerLogger {
    fn log_file(&self, record: &Record, timestamp: &str) {
        match OpenOptions::new().append(true).open(&self.path) {
            Ok(mut log_file) => {
                let log_string = format!(
                    "{}\t{}\t{}",
                    record.level().as_str(),
                    record.args(),
                    timestamp,
                );

                if let Err(err) = writeln!(log_file, "{log_string}") {
                    eprintln!("Failed to write log: {err}");
                }
            }
            Err(err) => {
                println!("Failed to open log file: {err}")
            }
        }
    }

    fn log_console(&self, record: &Record, timestamp: &str) {
        println!(
            "{}\t{}\t{}",
            &colorized_level(record),
            record.args(),
            timestamp,
        );
    }
}

impl BrokerLogger {
    pub fn new(config: &MqttConfig) -> Self {
        let path = ["logs"].iter().collect::<PathBuf>();

        if !fs::exists(&path).expect("Check file permissions.") {
            File::create(&path).expect("Could not create log file.");
        }

        Self {
            path,
            should_console_log: config.logger.should_console_log(),
        }
    }

    pub fn init(self, level: LevelFilter) -> Result<(), SetLoggerError> {
        log::set_max_level(level);
        log::set_boxed_logger(Box::new(self))
    }
}
