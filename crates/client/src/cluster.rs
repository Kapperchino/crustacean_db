use std::{
    fs,
    str::FromStr,
    sync::{Arc, Mutex},
};

use crustacean_core::error::ErrorCode;

use crate::database::lock;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionString {
    text: String,
    coordinator: String,
}

impl ConnectionString {
    pub fn coordinator(&self) -> &str {
        &self.coordinator
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }
}

impl FromStr for ConnectionString {
    type Err = ErrorCode;

    fn from_str(contents: &str) -> Result<Self, ErrorCode> {
        let text: String = contents
            .lines()
            .map(|line| line.split('#').next().unwrap_or_default().trim())
            .collect();
        text.split_once('@')
            .filter(|(cluster, _)| cluster.contains(':'))
            .and_then(|(_, coordinators)| coordinators.split(',').next())
            .filter(|coordinator| {
                coordinator
                    .rsplit_once(':')
                    .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok())
            })
            .map(|coordinator| Self {
                coordinator: coordinator.to_owned(),
                text: text.clone(),
            })
            .ok_or(ErrorCode::CONNECTION_STRING_INVALID)
    }
}

#[derive(Debug)]
enum Origin {
    Text,
    File(String),
}

#[derive(Debug)]
pub struct Cluster {
    origin: Origin,
    current: Mutex<Arc<ConnectionString>>,
}

impl From<ConnectionString> for Cluster {
    fn from(connection: ConnectionString) -> Self {
        Self {
            origin: Origin::Text,
            current: Mutex::new(Arc::new(connection)),
        }
    }
}

impl Cluster {
    pub fn from_file(path: String) -> Result<Self, ErrorCode> {
        let connection = read(&path)?;
        Ok(Self {
            origin: Origin::File(path),
            ..Self::from(connection)
        })
    }

    pub fn location(&self) -> &str {
        match &self.origin {
            Origin::Text => "",
            Origin::File(path) => path,
        }
    }

    pub fn connection_string(&self) -> Arc<ConnectionString> {
        lock(&self.current).clone()
    }

    pub fn refresh(&self) {
        match &self.origin {
            Origin::Text => (),
            Origin::File(path) => {
                let _ = read(path).map(|connection| *lock(&self.current) = Arc::new(connection));
            }
        }
    }
}

fn read(path: &str) -> Result<ConnectionString, ErrorCode> {
    fs::read_to_string(path)
        .map_err(|_| ErrorCode::NO_CLUSTER_FILE_FOUND)?
        .parse()
}
