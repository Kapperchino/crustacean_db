use bytes::Bytes;
use crustacean_encryption::{
    inquiry::UniqueId,
    proxy::{Duty, Settings},
    rest::connector::{LineEnding, Policy, Renewal, Sourcing},
};
use crustacean_knobs::{book::Knobs, knob::Knob, table};
use crustacean_runtime::event::Length;
use crustacean_web::rest::{client::RestKnobs, url::Openness};
use crustacean_wire::{
    interface::settings::{EncryptionKind, EncryptionMode},
    uid::Uid,
};

const LONGEST_KEY: usize = 56;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Rest,
    Trial,
    Unknown,
}

impl From<&str> for Service {
    fn from(name: &str) -> Self {
        match name {
            "RESTKmsConnector" => Self::Rest,
            "FDBPerfKmsConnector" => Self::Trial,
            _ => Self::Unknown,
        }
    }
}

impl Service {
    pub fn name(self) -> &'static str {
        match self {
            Self::Rest => "RESTKmsConnector",
            Self::Trial => "FDBPerfKmsConnector",
            Self::Unknown => "",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metadata {
    Served,
    Withheld,
}

#[derive(Clone, Debug, PartialEq)]
pub struct KeySettings {
    pub service: Service,
    pub metadata: Metadata,
    pub key_lifetime: i64,
    pub key_refresh_interval: i64,
    pub health_interval: i64,
    pub health_timeout: f64,
    pub metadata_lifetime: i64,
    pub metadata_refresh_interval: i64,
    pub longest_event: i32,
    pub trial_keys: u64,
    pub trial_place: String,
    pub policy: Policy,
    pub rest: RestKnobs,
}

fn text(knobs: &Knobs, knob: &Knob<&'static str>) -> Bytes {
    knobs.text(knob).into()
}

impl From<&Knobs> for KeySettings {
    fn from(knobs: &Knobs) -> Self {
        Self {
            service: Service::from(knobs.text(&table::KMS_CONNECTOR_TYPE).as_str()),
            metadata: match knobs.get(&table::ENABLE_REST_KMS_COMMUNICATION) {
                true => Metadata::Served,
                false => Metadata::Withheld,
            },
            key_lifetime: knobs.get(&table::ENCRYPT_CIPHER_KEY_CACHE_TTL),
            key_refresh_interval: knobs.get(&table::ENCRYPT_KEY_REFRESH_INTERVAL),
            health_interval: knobs.get(&table::ENCRYPT_KEY_HEALTH_CHECK_INTERVAL),
            health_timeout: knobs.get(&table::EKP_HEALTH_CHECK_REQUEST_TIMEOUT),
            metadata_lifetime: knobs.get(&table::BLOB_METADATA_CACHE_TTL),
            metadata_refresh_interval: knobs.get(&table::BLOB_METADATA_REFRESH_INTERVAL),
            longest_event: knobs.get(&table::ENCRYPT_PROXY_MAX_DBG_TRACE_LENGTH) as i32,
            trial_keys: knobs.get(&table::SIM_KMS_VAULT_MAX_KEYS) as u64,
            trial_place: knobs.text(&table::BG_URL),
            policy: policy(knobs),
            rest: RestKnobs {
                pooled_connections: knobs.get(&table::RESTCLIENT_MAX_CONNECTIONPOOL_SIZE) as i32,
                connect_tries: knobs.get(&table::RESTCLIENT_CONNECT_TRIES) as i32,
                connect_seconds: knobs.get(&table::RESTCLIENT_CONNECT_TIMEOUT) as i32,
                connection_seconds: knobs.get(&table::RESTCLIENT_MAX_CONNECTION_LIFE) as i32,
                request_tries: knobs.get(&table::RESTCLIENT_REQUEST_TRIES) as i32,
                request_seconds: knobs.get(&table::RESTCLIENT_REQUEST_TIMEOUT_SEC) as i32,
                detail: knobs.get(&table::REST_LOG_LEVEL) as i32,
                openness: match knobs.get(&table::REST_KMS_ALLOW_NOT_SECURE_CONNECTION) {
                    true => Openness::Allowed,
                    false => Openness::Refused,
                },
            },
        }
    }
}

fn policy(knobs: &Knobs) -> Policy {
    Policy {
        sourcing: match knobs
            .text(&table::REST_KMS_CONNECTOR_VALIDATION_TOKEN_MODE)
            .as_str()
        {
            "file" => Sourcing::Files,
            _ => Sourcing::Unknown,
        },
        urls_file: text(knobs, &table::REST_KMS_CONNECTOR_DISCOVER_KMS_URL_FILE),
        tokens: text(knobs, &table::REST_KMS_CONNECTOR_VALIDATION_TOKEN_DETAILS),
        token_limit: knobs.get(&table::REST_KMS_CONNECTOR_VALIDATION_TOKEN_MAX_SIZE) as i64,
        tokens_limit: knobs.get(&table::REST_KMS_CONNECTOR_VALIDATION_TOKENS_MAX_PAYLOAD_SIZE)
            as i64,
        line_ending: match knobs.get(&table::REST_KMS_CONNECTOR_REMOVE_TRAILING_NEWLINE) {
            true => LineEnding::Stripped,
            false => LineEnding::Kept,
        },
        renewal: match knobs.get(&table::REST_KMS_CONNECTOR_REFRESH_KMS_URLS) {
            true => {
                Renewal::Every(knobs.get(&table::REST_KMS_CONNECTOR_REFRESH_KMS_URLS_INTERVAL_SEC))
            }
            false => Renewal::Never,
        },
        key_version: knobs.get(&table::REST_KMS_CURRENT_CIPHER_REQUEST_VERSION) as i32,
        newest_key_version: knobs.get(&table::REST_KMS_MAX_CIPHER_REQUEST_VERSION) as i32,
        metadata_version: knobs.get(&table::REST_KMS_CURRENT_BLOB_METADATA_REQUEST_VERSION) as i32,
        newest_metadata_version: knobs.get(&table::REST_KMS_MAX_BLOB_METADATA_REQUEST_VERSION)
            as i32,
        longest_key: LONGEST_KEY,
        known_keys_endpoint: text(
            knobs,
            &table::REST_KMS_CONNECTOR_GET_ENCRYPTION_KEYS_ENDPOINT,
        ),
        latest_keys_endpoint: text(
            knobs,
            &table::REST_KMS_CONNECTOR_GET_LATEST_ENCRYPTION_KEYS_ENDPOINT,
        ),
        metadata_endpoint: text(knobs, &table::REST_KMS_CONNECTOR_GET_BLOB_METADATA_ENDPOINT),
    }
}

impl KeySettings {
    pub fn duty(&self, encryption: &EncryptionMode) -> Duty {
        match (encryption.kind, self.metadata) {
            (EncryptionKind::DomainAware | EncryptionKind::ClusterAware, _) => {
                Duty::KeysAndMetadata
            }
            (EncryptionKind::Disabled, Metadata::Served) => Duty::MetadataOnly,
            (EncryptionKind::Disabled, Metadata::Withheld) => Duty::Nothing,
        }
    }

    pub fn proxy(&self, id: Uid, kms: Uid, duty: Duty) -> Settings {
        Settings {
            id: UniqueId([id.first, id.second]),
            kms: UniqueId([kms.first, kms.second]),
            duty,
            key_lifetime: self.key_lifetime,
            key_refresh_interval: self.key_refresh_interval,
            health_interval: self.health_interval,
            health_timeout: self.health_timeout,
            metadata_lifetime: self.metadata_lifetime,
            metadata_refresh_interval: self.metadata_refresh_interval,
            longest_event: Length::UpTo(self.longest_event),
        }
    }
}
