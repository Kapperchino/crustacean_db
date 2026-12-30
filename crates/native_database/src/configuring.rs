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
use crustacean_core::{error::ErrorCode, tuple, version::Version};
use crustacean_knobs::{
    book::kind_of,
    knob::{Kind, Value},
};
use crustacean_native_client::race::first;
use crustacean_native_network::{
    cluster::{Cluster, Coordinator},
    seat::Seat,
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
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{database::NativeDatabase, fingerprint::fingerprint};

mod token {
    pub const GENERATION: u64 = 13;
    pub const KNOB: u64 = 14;
    pub const NAMES: u64 = 16;
    pub const COMMIT: u64 = 17;
}

const TEST_KINDS: [(&str, Kind); 5] = [
    ("bool", Kind::Bool),
    ("double", Kind::Double),
    ("int", Kind::Int),
    ("long", Kind::Long),
    ("string", Kind::Text),
];
const CHANGE_PAUSE: f64 = 0.1;
const NO_CLASS: &[u8] = &[0];
const BYTE_STRING: u8 = 1;
const YES: &[u8] = &[0x27];
const NO: &[u8] = &[0x26];
const ANY_KNOB: &[u8] = b"test";
const MISFORMED: Fault = Fault::genuine(ErrorCode::INVALID_OPTION_VALUE);
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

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
    places: Vec<Coordinator>,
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

fn kind_for(name: &str) -> Option<Kind> {
    let known = TEST_KINDS.into_iter().find(|(known, _)| {
        let plain = name.strip_prefix("test_atomic_");
        plain.or(name.strip_prefix("test_")) == Some(known)
    });
    kind_of(name).or(known.map(|(_, kind)| kind))
}

pub fn knob_value(name: &[u8], value: &Bytes) -> Result<KnobValue, Fault> {
    let name = std::str::from_utf8(name).unwrap_or_default();
    let kind = kind_for(name).ok_or(Fault::genuine(ErrorCode::INVALID_OPTION))?;
    let read = kind.read(&String::from_utf8_lossy(value));
    match (kind, read.ok_or(MISFORMED)?) {
        (_, Value::Real(number)) => Ok(KnobValue::Double(number)),
        (Kind::Int, Value::Whole(number)) => {
            let number = number.try_into().map_err(|_| MISFORMED)?;
            Ok(KnobValue::Int(number))
        }
        (_, Value::Whole(number)) => Ok(KnobValue::Long(number)),
        (_, Value::Switch(switch)) => Ok(KnobValue::Bool(switch.into())),
        (_, Value::Text(_)) => Ok(KnobValue::Text(value.clone())),
    }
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
        coordinator: &Coordinator,
        asked: u64,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q + 'static,
    ) -> Operation<Q::Reply>
    where
        Q::Reply: Clone + 'static,
    {
        let coordinator = coordinator.clone();
        let tuning = self.database.tuning();
        let patience = match asked {
            token::GENERATION => tuning.generation_patience,
            token::COMMIT => tuning.commit_patience,
            _ => tuning.answer_patience,
        };
        let (network, host) = (
            self.database.network().clone(),
            self.database.host().clone(),
        );
        let asked = async move {
            Seat::at(&network, &coordinator, asked)
                .insist(request)
                .await
        };
        let expired = async move {
            let elapsed = host.pause(patience, Priority::DEFAULT_DELAY).await;
            elapsed.and(Err(Fault::genuine(ErrorCode::TIMED_OUT)))
        };
        async move { first(asked, expired).await }.boxed_local()
    }
}

impl Audience {
    fn chosen(&self) -> &Coordinator {
        let host = self.assembly.database.host();
        &self.places[host.between(0..self.places.len() as i64) as usize]
    }
}

impl Readers for Audience {
    fn value(&self, generation: Generation, key: &ConfigKey) -> Operation<Option<Setting>> {
        let (coordinators, key) = (self.assembly.fingerprint, wire_key(key));
        let request = move |reply| KnobRequest {
            coordinators,
            generation: wire(generation),
            key: key.clone(),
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
                    class: class.clone(),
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
        self.cluster.len()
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
        let coordinator = &self.cluster.coordinators()[node];
        self.ask(coordinator, token::GENERATION, request)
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
                    generation: generation.clone(),
                    mutations: mutations.clone(),
                    annotation: annotation.clone(),
                    reply,
                };
                let coordinator = &self.cluster.coordinators()[node];
                let asked = self.ask(coordinator, token::COMMIT, request);
                asked.map_ok(drop).boxed_local()
            }
        }
    }

    fn gather(&self, readers: &[usize], _: Errand) -> Operation<Audience> {
        let coordinators = self.cluster.coordinators();
        let audience = Audience {
            places: readers
                .iter()
                .map(|reader| coordinators[*reader].clone())
                .collect(),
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
        let tuning = self.0.tuning();
        Patience {
            opening: tuning.generation_patience,
            longest_pause: tuning.longest_rest,
        }
    }

    fn key(&self, name: &Bytes) -> Result<ConfigKey, Fault> {
        let elements = tuple::parsed(name).unwrap_or_default();
        let text = |element: &Bytes| tuple::text(element).map(Bytes::from);
        let is_plain = |element: &Bytes| element.first() == Some(&BYTE_STRING);
        let key = match &elements[..] {
            [class, knob] if class == NO_CLASS => {
                text(knob).map(|knob| ConfigKey { class: None, knob })
            }
            [class, knob] if is_plain(class) && is_plain(knob) => {
                text(class).zip(text(knob)).map(|(class, knob)| ConfigKey {
                    class: Some(class),
                    knob,
                })
            }
            _ => None,
        };
        key.ok_or(Fault::genuine(ErrorCode::INVALID_CONFIG_DB_KEY))
    }

    fn setting(&self, name: &Bytes, value: &Bytes) -> Result<Amendment, Fault> {
        let key = self.key(name)?;
        let knob = knob_value(&key.knob, value)?;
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
        let read = |name: &str, value: &'static str| knob_value(name.as_bytes(), &value.into());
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
