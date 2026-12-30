use std::rc::Rc;

use crustacean_core::{tag::Locality, version::Version};
use crustacean_log_cursor::{
    cursor::Shared,
    network::Signal,
    transactions::{Locale, LogSystem, Patience, TransactionLog, View},
};
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promised};
use futures::FutureExt;

use super::lineage::Lineage;
use crate::{
    log::{
        keeper::{Rails, Sheet},
        realm::{Realm, Scope},
    },
    voice::Voice,
};

const PATIENCE: Patience = Patience {
    first: 1.0,
    later: 5.0,
};
const BLOCK: usize = 100_000;

pub struct Recital(Rc<Lineage>);

pub struct Joined(Promised<()>);

impl Signal for Joined {
    fn wait(&self) -> Operation<()> {
        self.0.clone().boxed_local()
    }
}

impl LogSystem for Recital {
    type Page = Sheet;
    type Signal = Joined;

    fn end(&self) -> Result<Version, Fault> {
        Ok(self.0.end())
    }

    fn peek(&self, view: View) -> Result<Shared<Sheet>, Fault> {
        let rails = Rails {
            voice: self.0.voice.clone(),
            network: self.0.network.clone(),
        };
        let realm = Realm::current(rails, &self.0.described(), Scope::Current)?;
        Ok(realm.ended_at(self.0.recover_at).peek_state(view))
    }

    fn locale(&self) -> Option<Locale> {
        let config = self.0.config.borrow();
        let primary = config.log_sets.first().map(|set| set.locality);
        Some(Locale {
            primary: primary.unwrap_or(Locality::INVALID),
            secondary: Locality::INVALID,
            known_committed: self.0.known_committed,
        })
    }

    fn next_locale_change(&self) -> Option<Joined> {
        Some(Joined(self.0.berths.joined.next()))
    }
}

pub type StateReader = TransactionLog<Voice, Recital>;

pub fn read_state(old: &Rc<Lineage>, popped: Version) -> Result<Rc<StateReader>, Fault> {
    let voice = old.voice.clone();
    TransactionLog::recovering(voice, Recital(old.clone()), popped, PATIENCE, BLOCK)
}
