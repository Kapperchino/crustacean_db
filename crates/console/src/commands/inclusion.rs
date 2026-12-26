use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::key::KeyRange;
use crustacean_management::exclusion::{COMMANDED, Exclusion, LOCALITY, Verdict as Sentence};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

use crate::{
    commands::attempts::{OPERATOR, attempt},
    desk::{Desk, Verdict},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Named,
    Everyone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Pardon {
    sentence: Sentence,
    reach: Reach,
    servers: Vec<Exclusion>,
    localities: Vec<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unknown(Bytes);

impl Unknown {
    pub fn or_server(host: &impl Host, word: &Bytes) -> Result<Exclusion, Self> {
        Some(Exclusion::parse(host, word))
            .filter(Exclusion::is_valid)
            .ok_or_else(|| Self(word.clone()))
    }

    pub fn explain<D: Desk>(&self, desk: &D) {
        let word = String::from_utf8_lossy(&self.0);
        desk.warn(&format!(
            "ERROR: '{word}' is neither a valid network endpoint address nor a locality\n"
        ));
        if word.contains(":tls") {
            desk.tell("        Do not include the `:tls' suffix when naming a process\n");
        }
    }
}

fn section(list: &str, end: &str) -> Bytes {
    [COMMANDED, list.as_bytes(), end.as_bytes()].concat().into()
}

pub fn whole(list: &str) -> Result<KeyRange, Fault> {
    KeyRange::new(section(list, "/"), section(list, "0")).map_err(Fault::genuine)
}

pub fn below(list: &str, name: &[u8]) -> Bytes {
    [&section(list, "/")[..], name].concat().into()
}

impl Pardon {
    const NOBODY: Self = Self {
        sentence: Sentence::Excluded,
        reach: Reach::Named,
        servers: Vec::new(),
        localities: Vec::new(),
    };

    fn read(host: &impl Host, words: &[Bytes]) -> Result<Self, Unknown> {
        words.iter().try_fold(Self::NOBODY, |mut pardon, word| {
            let is_locality = word.starts_with(LOCALITY) && word.contains(&b':');
            match (&word[..], is_locality) {
                (b"all", _) => pardon.reach = Reach::Everyone,
                (b"failed", _) => pardon.sentence = Sentence::Failed,
                (_, true) => pardon.localities.push(word.clone()),
                (_, false) => pardon.servers.push(Unknown::or_server(host, word)?),
            }
            Ok(pardon)
        })
    }

    fn server_ranges(&self) -> Result<Vec<KeyRange>, Fault> {
        let list = self.sentence.servers();
        let pardoned = |server: &Exclusion| {
            let address = server.to_string();
            let own = KeyRange::single(below(list, address.as_bytes()));
            let end = |mark: &str| below(list, (address.clone() + mark).as_bytes());
            let ports = match server.port {
                0 => Some(KeyRange::new(end(":"), end(";")).map_err(Fault::genuine)?),
                _ => None,
            };
            Ok([Some(own), ports].into_iter().flatten())
        };
        match self.reach {
            Reach::Everyone => whole(list).map(|range| vec![range]),
            Reach::Named => {
                let ranges: Result<Vec<_>, Fault> = self.servers.iter().map(pardoned).collect();
                Ok(ranges?.into_iter().flatten().collect())
            }
        }
    }

    fn locality_ranges(&self) -> Result<Vec<KeyRange>, Fault> {
        let list = self.sentence.localities();
        let localities = self.localities.iter();
        match self.reach {
            Reach::Everyone => whole(list).map(|range| vec![range]),
            Reach::Named => Ok(localities
                .map(|locality| KeyRange::single(below(list, locality)))
                .collect()),
        }
    }
}

async fn clear<D: Desk>(desk: &D, ranges: &[KeyRange], trouble: Event) -> Result<(), Fault> {
    let work = async |transaction: &D::Transaction| {
        ranges
            .iter()
            .try_for_each(|range| transaction.clear(range))?;
        transaction.commit().await
    };
    attempt(desk, OPERATOR, async |transaction| {
        work(transaction).await.inspect_err(|fault| {
            let trouble = trouble.clone().by(Reporter::Nobody);
            desk.host().report(trouble.because(*fault));
        })
    })
    .await
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match (words.len(), Pardon::read(desk.host(), &words[1..])) {
        (1, _) => Ok(Verdict::Misused),
        (_, Err(unknown)) => {
            unknown.explain(desk);
            Ok(Verdict::Failed)
        }
        (_, Ok(pardon)) => {
            let servers = pardon.server_ranges()?;
            if !servers.is_empty() {
                clear(desk, &servers, Event::info(c"IncludeServersError")).await?;
            }
            let localities = pardon.locality_ranges()?;
            if !localities.is_empty() {
                clear(desk, &localities, Event::info(c"IncludeLocalitiesError")).await?;
            }
            Ok(Verdict::Done)
        }
    }
}
