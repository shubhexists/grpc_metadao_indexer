use std::{env, fs, path::Path};
use serde::{Deserialize, Serialize};
use crate::errors::ConfigError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub grpc: GrpcConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrpcConfig {
    pub endpoint: String,
    pub x_token: String,
    pub connect_timeout_seconds: u64,
    pub request_timeout_seconds: u64,
    pub max_message_size_bytes: usize,
    pub retry_attempts: u32,
    pub retry_base_delay_ms: u64,
}

impl Config {
    pub fn from_env() -> std::result::Result<Self, ConfigError> {
        let grpc_endpoint = env::var("GRPC_ENDPOINT")
            .map_err(|_| ConfigError::MissingConfig("GRPC_ENDPOINT".to_string()))?;

        let grpc_token = env::var("GRPC_X_TOKEN")
            .map_err(|_| ConfigError::MissingConfig("GRPC_X_TOKEN".to_string()))?;

        Ok(Config {
            grpc: GrpcConfig {
                endpoint: grpc_endpoint,
                x_token: grpc_token,
                connect_timeout_seconds: env::var("GRPC_CONNECT_TIMEOUT")
                    .unwrap_or_else(|_| "10".to_string())
                    .parse()
                    .map_err(|_| ConfigError::InvalidValue("GRPC_CONNECT_TIMEOUT".to_string()))?,
                request_timeout_seconds: env::var("GRPC_REQUEST_TIMEOUT")
                    .unwrap_or_else(|_| "10".to_string())
                    .parse()
                    .map_err(|_| ConfigError::InvalidValue("GRPC_REQUEST_TIMEOUT".to_string()))?,
                max_message_size_bytes: env::var("GRPC_MAX_MESSAGE_SIZE")
                    .unwrap_or_else(|_| "1073741824".to_string()) // 1GB
                    .parse()
                    .map_err(|_| ConfigError::InvalidValue("GRPC_MAX_MESSAGE_SIZE".to_string()))?,
                retry_attempts: env::var("GRPC_RETRY_ATTEMPTS")
                    .unwrap_or_else(|_| "3".to_string())
                    .parse()
                    .map_err(|_| ConfigError::InvalidValue("GRPC_RETRY_ATTEMPTS".to_string()))?,
                retry_base_delay_ms: env::var("GRPC_RETRY_BASE_DELAY_MS")
                    .unwrap_or_else(|_| "1000".to_string())
                    .parse()
                    .map_err(|_| {
                        ConfigError::InvalidValue("GRPC_RETRY_BASE_DELAY_MS".to_string())
                    })?,
            },
        })
    }

    pub fn from_file<P: AsRef<Path>>(path: P) -> std::result::Result<Self, ConfigError> {
        let content = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content).map_err(|e| {
            ConfigError::InvalidValue(format!("Failed to parse config file: {}", e))
        })?;
        Ok(config)
    }

    pub fn from_file_or_env<P: AsRef<Path>>(path: P) -> std::result::Result<Self, ConfigError> {
        if path.as_ref().exists() {
            Self::from_file(path)
        } else {
            Self::from_env()
        }
    }
}
