use std::rc::Rc;

use bytes::Bytes;
use crustacean_configuration::{
    client::{
        Catalogue, ConfigTransaction,
        draft::{Amendment, Proposal},
        nodes::{Dictionary, Directory, Errand, Nodes, Patience, Readers, Residence, Setting},
        quorum::QuorumTransaction,
    },
    generation::Generation,
    key::ConfigKey,
};
use crustacean_core::{address::Address, error::ErrorCode, tuple, version::Version};
use crustacean_native_client::race::first;
use crustacean_native_network::{
    cluster::{Cluster, well_known},
    service::Remote,
    station::Native,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::configuration::{
        CommitAnnotation, ConfigGeneration, Document, GenerationRequest, KnobCommitRequest,
        KnobKey, KnobMutation, KnobNamesRequest, KnobRequest, KnobValue, StoredKnob,
    },
    reply::{ReplyPromise, Request},
};
use futures::{
    FutureExt, TryFutureExt,
    future::{pending, ready},
};

use crate::{database::NativeDatabase, fingerprint::fingerprint};

mod token {
    pub const GENERATION: u64 = 13;
    pub const KNOB: u64 = 14;
    pub const NAMES: u64 = 16;
    pub const COMMIT: u64 = 17;
}

const KINDS: &str = include_str!("knob_kinds.txt");
const PATIENCE: Patience = Patience {
    opening: 3.0,
    longest_pause: 20.0,
};
const ANSWER_PATIENCE: f64 = 3.0;
const CHANGE_PAUSE: f64 = 0.1;
const NO_CLASS: &[u8] = &[0];
const YES: &[u8] = &[0x27];
const NO: &[u8] = &[0x26];
const ANY_KNOB: &[u8] = b"test";
const MISFORMED: Fault = Fault::genuine(ErrorCode::INVALID_OPTION_VALUE);
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);
const LOST: Fault = Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED);

#[derive(Clone)]
pub struct Assembly {
    database: NativeDatabase,
    cluster: Cluster,
    fingerprint: u64,
}

#[derive(Clone)]
pub struct NativeDirectory(NativeDatabase);

pub struct Audience {
    assembly: Assembly,
    places: Vec<Address>,
}

pub type NativeConfiguration = Rc<QuorumTransaction<NativeDirectory>>;

pub fn begin(database: &NativeDatabase) -> NativeConfiguration {
    QuorumTransaction::new(NativeDirectory(database.clone()))
}

fn wire(generation: Generation) -> ConfigGeneration {
    ConfigGeneration {
        committed: generation.committed,
        live: generation.live,
    }
}

fn wire_key(key: &ConfigKey) -> KnobKey {
    KnobKey {
        class: key.class.clone(),
        knob: key.knob.clone(),
    }
}

fn whole(text: &str) -> Option<i64> {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => (-1, digits),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let hexadecimal = digits
        .strip_prefix("0x")
        .or_else(|| digits.strip_prefix("0X"));
    let number = match (hexadecimal, digits.strip_prefix('0')) {
        (Some(digits), _) => i128::from_str_radix(digits, 16),
        (None, Some(digits)) if !digits.is_empty() => i128::from_str_radix(digits, 8),
        (None, _) => digits.parse(),
    };
    number
        .ok()
        .and_then(|number| (sign * number).try_into().ok())
}

fn switch(text: &str) -> Option<Flag> {
    match text.to_ascii_lowercase().as_str() {
        "true" => Some(Flag::On),
        "false" => Some(Flag::Off),
        text => whole(text).map(|number| match number {
            0 => Flag::Off,
            _ => Flag::On,
        }),
    }
}

fn knob(name: &[u8], value: &Bytes) -> Result<KnobValue, Fault> {
    let kinds = KINDS.lines().filter_map(|line| line.split_once(' '));
    let mut kinds = kinds.filter(|(known, _)| known.as_bytes() == name);
    let (_, kind) = kinds
        .next()
        .ok_or(Fault::genuine(ErrorCode::INVALID_OPTION))?;
    let text = String::from_utf8_lossy(value);
    let read = match kind {
        "int" => whole(&text)
            .and_then(|number| number.try_into().ok())
            .map(KnobValue::Int),
        "long" => whole(&text).map(KnobValue::Long),
        "double" => text.parse().ok().map(KnobValue::Double),
        "bool" => switch(&text).map(KnobValue::Bool),
        _ => Some(KnobValue::Text(value.clone())),
    };
    read.ok_or(MISFORMED)
}

fn setting(value: &KnobValue) -> Setting {
    Setting {
        packed: match value {
            KnobValue::Int(number) => tuple::of_integer((*number).into()),
            KnobValue::Long(number) => tuple::of_integer(*number),
            KnobValue::Double(number) => tuple::of_real(*number),
            KnobValue::Bool(Flag::On) => Bytes::from_static(YES),
            KnobValue::Bool(Flag::Off) => Bytes::from_static(NO),
            KnobValue::Text(text) => tuple::bytes(text),
        },
        text: value.to_string().into(),
    }
}

impl Assembly {
    fn of(database: &NativeDatabase) -> Self {
        let cluster = database.record().cluster();
        Self {
            fingerprint: fingerprint(&cluster.connection()),
            database: database.clone(),
            cluster,
        }
    }

    fn ask<Q: Request + 'static>(
        &self,
        address: Address,
        token: u64,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q + 'static,
    ) -> Operation<Q::Reply>
    where
        Q::Reply: Clone + 'static,
    {
        let (network, host) = (
            self.database.network().clone(),
            self.database.host().clone(),
        );
        let asked = async move {
            let remote: Remote<Q> = Remote::at(&network, well_known(address, token));
            match remote.ask(request).await {
                Err(LOST) => pending().await,
                answered => answered,
            }
        };
        let expired = async move {
            let elapsed = host.pause(ANSWER_PATIENCE, Priority::DEFAULT_DELAY).await;
            elapsed.and(Err(Fault::genuine(ErrorCode::TIMED_OUT)))
        };
        async move { first(asked, expired).await }.boxed_local()
    }
}

impl Audience {
    fn chosen(&self) -> Address {
        let host = self.assembly.database.host();
        self.places[host.between(0..self.places.len() as i64) as usize]
    }
}

impl Readers for Audience {
    fn value(&self, generation: Generation, key: &ConfigKey) -> Operation<Option<Setting>> {
        let (coordinators, key) = (self.assembly.fingerprint, wire_key(key));
        let request = move |reply| KnobRequest {
            coordinators,
            generation: wire(generation),
            key,
            reply,
        };
        let asked = self.assembly.ask(self.chosen(), token::KNOB, request);
        asked
            .map_ok(|reply| reply.value.map(|stored| setting(&stored.value)))
            .boxed_local()
    }

    fn names(&self, generation: Generation, catalogue: &Catalogue) -> Operation<Vec<Bytes>> {
        let coordinators = self.assembly.fingerprint;
        let class = match catalogue {
            Catalogue::Classes => Err(Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION)),
            Catalogue::GlobalKnobs => Ok(None),
            Catalogue::KnobsOf(class) => Ok(Some(class.clone())),
        };
        match class {
            Err(fault) => ready(Err(fault)).boxed_local(),
            Ok(class) => {
                let request = move |reply| KnobNamesRequest {
                    coordinators,
                    generation: wire(generation),
                    class,
                    reply,
                };
                let asked = self.assembly.ask(self.chosen(), token::NAMES, request);
                asked.map_ok(|reply| reply.names).boxed_local()
            }
        }
    }
}

impl Nodes for Assembly {
    type Readers = Audience;

    fn count(&self) -> usize {
        self.cluster.coordinators.len()
    }

    fn residence(&self) -> Residence {
        match self.database.record().cluster() == self.cluster {
            true => Residence::Current,
            false => Residence::Abandoned,
        }
    }

    fn open(&self, node: usize, seen: Option<Version>) -> Operation<Generation> {
        let coordinators = self.fingerprint;
        let request = move |reply| GenerationRequest {
            coordinators,
            last_seen: seen,
            reply,
        };
        let address = self.cluster.coordinators[node];
        self.ask(address, token::GENERATION, request)
            .map_ok(|reply| Generation {
                committed: reply.generation.committed,
                live: reply.generation.live,
            })
            .boxed_local()
    }

    fn commit(&self, node: usize, proposal: &Proposal) -> Operation<()> {
        let documents = proposal.amendments.iter();
        let mutations: Result<Vec<_>, _> = documents.map(KnobMutation::read).collect();
        let (coordinators, generation) = (self.fingerprint, wire(proposal.generation));
        let annotation = CommitAnnotation {
            timestamp: proposal.annotation.timestamp,
            description: proposal.annotation.description.clone(),
        };
        match mutations {
            Err(_) => ready(Err(UNREADABLE)).boxed_local(),
            Ok(mutations) => {
                let request = move |reply| KnobCommitRequest {
                    coordinators,
                    generation,
                    mutations,
                    annotation,
                    reply,
                };
                let address = self.cluster.coordinators[node];
                let asked = self.ask(address, token::COMMIT, request);
                asked.map_ok(drop).boxed_local()
            }
        }
    }

    fn gather(&self, readers: &[usize], _: Errand) -> Operation<Audience> {
        let coordinators = &self.cluster.coordinators;
        let audience = Audience {
            places: readers.iter().map(|reader| coordinators[*reader]).collect(),
            assembly: self.clone(),
        };
        ready(Ok(audience)).boxed_local()
    }
}

impl Dictionary for NativeDirectory {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.host()
    }

    fn patience(&self) -> Patience {
        PATIENCE
    }

    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault> {
        let elements = tuple::parsed(name).unwrap_or_default();
        let text = |element: &Bytes| tuple::text(element).map(Bytes::from);
        let key = match &elements[..] {
            [class, knob] if class == NO_CLASS => {
                text(knob).map(|knob| ConfigKey { class: None, knob })
            }
            [class, knob] => text(class).zip(text(knob)).map(|(class, knob)| ConfigKey {
                class: Some(class),
                knob,
            }),
            _ => None,
        };
        key.ok_or(Fault::genuine(ErrorCode::INVALID_CONFIG_DB_KEY))
    }

    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault> {
        let key = self.key(name)?;
        let knob = knob(&key.knob, value)?;
        Ok(amendment(&key, Some(StoredKnob { value: knob })))
    }

    fn clearing(&self, name: &Bytes) -> Result<Amendment, Fault> {
        self.key(name).map(|key| amendment(&key, None))
    }
}

fn amendment(key: &ConfigKey, value: Option<StoredKnob>) -> Amendment {
    let document = KnobMutation {
        key: wire_key(key),
        value,
    }
    .document();
    Amendment {
        size: document.len() as i64,
        document,
    }
}

impl Directory for NativeDirectory {
    type Nodes = Assembly;

    fn nodes(&self) -> Assembly {
        Assembly::of(&self.0)
    }
}

pub async fn confirm(database: NativeDatabase) -> Result<(), Fault> {
    let transaction = begin(&database);
    let name = Bytes::from([NO_CLASS, &tuple::bytes(ANY_KNOB)].concat());
    let mut found = transaction.clone().value(name.clone()).await;
    while let Err(fault) = found {
        let doubt = Event::info(c"ChangeQuorumCheckerNewCoordinatorsError");
        database.host().report(doubt.because(fault));
        match fault.code {
            ErrorCode::COORDINATORS_CHANGED => {
                let host = database.host();
                host.pause_about(CHANGE_PAUSE, Priority::DEFAULT_DELAY)
                    .await?;
                transaction.reset();
            }
            _ => transaction.clone().recover(fault).await?,
        }
        found = transaction.clone().value(name.clone()).await;
    }
    let online = Event::info(c"ChangeQuorumCheckerNewCoordinatorsOnline");
    database.host().report(online);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_read_as_the_kind_of_its_knob() {
        let read = |name: &str, value: &'static str| knob(name.as_bytes(), &value.into());
        assert_eq!(read("test_int", "0x10"), Ok(KnobValue::Int(16)));
        assert_eq!(read("test_int", "-010"), Ok(KnobValue::Int(-8)));
        assert_eq!(read("test_int", "4294967296"), Err(MISFORMED));
        assert_eq!(
            read("test_long", "4294967296"),
            Ok(KnobValue::Long(1 << 32))
        );
        assert_eq!(read("test_double", "1e3"), Ok(KnobValue::Double(1e3)));
        assert_eq!(read("test_double", "1x"), Err(MISFORMED));
        assert_eq!(read("test_bool", "TRUE"), Ok(KnobValue::Bool(Flag::On)));
        assert_eq!(read("test_bool", "0"), Ok(KnobValue::Bool(Flag::Off)));
        assert_eq!(read("test_string", "a"), Ok(KnobValue::Text("a".into())));
        let unknown = Err(Fault::genuine(ErrorCode::INVALID_OPTION));
        assert_eq!(read("test", "a"), unknown);
    }
}
