use bytes::Bytes;
use crustacean_runtime::{
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
};
use futures::{FutureExt, select_biased};

use crate::{recruiting::Held, roster::ServerId, tracker::Answer};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Zone {
    pub datacenter: Option<Bytes>,
    pub hall: Option<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Partner {
    pub server: ServerId,
    pub version: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Success {
    Reached,
    Failed,
    TimedOut,
}

#[derive(Default)]
pub struct Pairing {
    zone: Option<Zone>,
    server: Promise<Option<Partner>>,
    twin: Promise<Answer>,
    complete: Promise<()>,
}

impl Pairing {
    pub fn within(zone: Zone) -> Self {
        Self {
            zone: Some(zone),
            ..Self::default()
        }
    }

    pub fn held(&self, zone: &Zone) -> Held {
        match &self.zone {
            None => Held::Nothing,
            Some(own) if own == zone => Held::Here,
            Some(_) => Held::Elsewhere,
        }
    }

    pub fn cancel(&self) {
        let undecided = !self.server.is_settled() && !self.twin.is_settled();
        if self.zone.is_some() && undecided {
            self.server.settle(Ok(None));
            self.twin.settle(Ok(Answer::No));
            self.complete.settle(Ok(()));
        }
    }

    pub fn settle_twin(&self, success: Answer) -> Answer {
        self.settle(&self.twin, success)
    }

    pub fn settle_server(&self, partner: Option<Partner>) -> Answer {
        self.settle(&self.server, partner)
    }

    pub fn finish(&self) {
        self.settle(&self.complete, ());
    }

    pub fn partner(&self) -> Promised<Option<Partner>> {
        self.server.promised()
    }

    pub fn completed(&self) -> Promised<()> {
        self.complete.promised()
    }

    pub async fn twin_within(&self, host: &impl Host, seconds: f64) -> Success {
        let mut expired = host.pause(seconds, Priority::DEFAULT_DELAY).fuse();
        select_biased! {
            twin = self.twin.promised().fuse() => match twin {
                Ok(Answer::Yes) => Success::Reached,
                Ok(Answer::No) | Err(_) => Success::Failed,
            },
            _ = expired => Success::TimedOut,
        }
    }

    fn settle<T>(&self, promise: &Promise<T>, value: T) -> Answer {
        match (&self.zone, promise.is_settled()) {
            (Some(_), false) => {
                promise.settle(Ok(value));
                Answer::Yes
            }
            (None, _) | (Some(_), true) => Answer::No,
        }
    }
}
