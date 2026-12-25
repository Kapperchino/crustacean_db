use bytes::Bytes;
use crustacean_coordination::codec::Coded;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::key::ConfigKey;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Knob {
    pub document: Bytes,
    pub text: Bytes,
}

impl Coded for Knob {
    fn write(&self, output: &mut Vec<u8>) {
        self.document.write(output);
        self.text.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            document: Bytes::read(input)?,
            text: Bytes::read(input)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Set(Knob),
    Clear,
}

impl Coded for Change {
    fn write(&self, output: &mut Vec<u8>) {
        match self {
            Self::Set(knob) => {
                true.write(output);
                knob.write(output);
            }
            Self::Clear => false.write(output),
        }
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Option::read(input).map(|knob| knob.map_or(Self::Clear, Self::Set))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mutation {
    pub key: ConfigKey,
    pub change: Change,
    pub document: Bytes,
}

impl Coded for Mutation {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.change.write(output);
        self.document.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: ConfigKey::read(input)?,
            change: Change::read(input)?,
            document: Bytes::read(input)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Annotation {
    pub timestamp: f64,
    pub description: Bytes,
}

impl Coded for Annotation {
    fn write(&self, output: &mut Vec<u8>) {
        self.timestamp.write(output);
        self.description.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            timestamp: f64::read(input)?,
            description: Bytes::read(input)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned<T> {
    pub version: Version,
    pub content: T,
}

impl<T: Coded> Coded for Versioned<T> {
    fn write(&self, output: &mut Vec<u8>) {
        self.version.0.write(output);
        self.content.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            version: Version(i64::read(input)?),
            content: T::read(input)?,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Changes {
    pub mutations: Vec<Versioned<Mutation>>,
    pub annotations: Vec<Versioned<Annotation>>,
}

impl Coded for Changes {
    fn write(&self, output: &mut Vec<u8>) {
        self.mutations.write(output);
        self.annotations.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            mutations: Vec::read(input)?,
            annotations: Vec::read(input)?,
        })
    }
}
