use std::cell::RefCell;

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{try_join, try_join_all},
};

use crate::{
    cluster::{Cluster, Imposition, Row, Transaction},
    counter::BusyTag,
    ledger::{
        AUTOMATION, Cause, CauseCode, MOST_MANUAL, Origin, SIGNAL, THROTTLES, ThrottleKey,
        ThrottleValue,
    },
    limit::{ClientLimits, TagLimit},
    tag::Tag,
    throttler::StorageLoad,
    throttles::{AutoKnobs, Automation, Throttles},
    witness::attempted,
};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct TagKnobs {
    pub automatic: AutoKnobs,
    pub default_automation: Automation,
    pub most_manual_tags: i64,
    pub cleanup_interval: f64,
    pub least_cost: f64,
    pub longest_queue: i64,
    pub longest_lag: i64,
}

#[derive(Clone, Copy)]
enum Publicity {
    Pending,
    Published,
}

struct State {
    throttles: Throttles,
    automation: Automation,
    revision: u64,
}

pub struct TagThrottler<H, C> {
    host: H,
    cluster: C,
    knobs: TagKnobs,
    state: RefCell<State>,
}

impl<H: Host, C: Cluster> TagThrottler<H, C> {
    pub fn new(host: H, cluster: C, knobs: TagKnobs) -> Self {
        Self {
            host,
            cluster,
            knobs,
            state: RefCell::new(State {
                throttles: Throttles::new(knobs.automatic),
                automation: Automation::Disabled,
                revision: 0,
            }),
        }
    }

    pub fn revision(&self) -> u64 {
        self.state.borrow().revision
    }

    pub fn automation(&self) -> Automation {
        self.state.borrow().automation
    }

    pub fn automatic_count(&self) -> usize {
        self.state.borrow().throttles.automatic_count()
    }

    pub fn manual_count(&self) -> usize {
        self.state.borrow().throttles.manual_count()
    }

    pub fn add_requests(&self, tag: &Tag, requests: i32) {
        self.state
            .borrow_mut()
            .throttles
            .add_requests(tag, requests, self.host.now());
    }

    pub fn client_limits(&self) -> Vec<ClientLimits> {
        let State {
            throttles,
            automation,
            ..
        } = &mut *self.state.borrow_mut();
        throttles.client_limits(*automation, &self.host)
    }

    pub fn observe(&self, load: &StorageLoad<'_>) -> Result<Operation<()>, Fault> {
        let is_strained =
            load.queue > self.knobs.longest_queue || load.lag > self.knobs.longest_lag;
        [
            (load.writes, Cause::BusyWrite),
            (load.reads, Cause::BusyRead),
        ]
        .into_iter()
        .filter(|_| is_strained)
        .flat_map(|(busy, cause)| busy.iter().map(move |busy| (busy, cause)))
        .filter_map(|(busy, cause)| self.restrain(busy, cause))
        .collect::<Result<Vec<_>, Fault>>()
        .map(|impositions| try_join_all(impositions).map_ok(|_| ()).boxed_local())
    }

    pub async fn expire(&self) -> Result<(), Fault> {
        loop {
            self.host
                .pause(self.knobs.cleanup_interval, Priority::DEFAULT_DELAY)
                .await?;
            self.cluster.expire_throttles();
        }
    }

    pub async fn monitor(&self) -> Result<(), Fault> {
        let mut publicity = Publicity::Pending;
        let transaction = self.cluster.transaction();
        loop {
            transaction.restart();
            while let Err(fault) = attempted(
                |fault| transaction.recover(fault),
                self.follow(&transaction, &mut publicity),
            )
            .await
            {
                self.host
                    .report(Event::info(c"RatekeeperMonitorThrottlingChangesError").because(fault));
                transaction.recover(fault).await?;
            }
        }
    }

    async fn follow(
        &self,
        transaction: &C::Transaction,
        publicity: &mut Publicity,
    ) -> Result<(), Fault> {
        transaction.prepare();
        let rows = transaction.scan(THROTTLES);
        let setting = transaction.get(AUTOMATION);
        match publicity {
            Publicity::Pending => {
                transaction.set(MOST_MANUAL, &self.knobs.most_manual_tags.to_le_bytes())?;
            }
            Publicity::Published => {}
        }
        let (rows, setting) = try_join(rows, setting).await?;
        self.adopt_setting(setting, transaction, *publicity)?;
        self.host.report(
            Event::info(c"RatekeeperReadThrottledTags").detail(c"NumThrottledTags", rows.len()),
        );
        let throttles = self.rebuilt(&rows, transaction)?;
        {
            let mut state = self.state.borrow_mut();
            state.throttles = throttles;
            state.revision += 1;
        }
        let signalled = transaction.watch(SIGNAL);
        transaction.commit().await?;
        *publicity = Publicity::Published;
        signalled.await?;
        self.host.report(Event::info(c"RatekeeperThrottleSignaled"));
        Ok(())
    }

    fn adopt_setting(
        &self,
        setting: Option<Bytes>,
        transaction: &C::Transaction,
        publicity: Publicity,
    ) -> Result<(), Fault> {
        let default = self.knobs.default_automation;
        let setting = Setting::from(setting);
        let (automation, announcement) = match (&setting, self.automation()) {
            (Setting::Specified(Automation::Disabled), Automation::Enabled) => (
                Automation::Disabled,
                Some(Event::info(c"AutoTagThrottlingDisabled")),
            ),
            (Setting::Specified(Automation::Enabled), Automation::Disabled) => (
                Automation::Enabled,
                Some(Event::info(c"AutoTagThrottlingEnabled")),
            ),
            (Setting::Specified(unchanged), _) => (*unchanged, None),
            (Setting::Unknown(value), _) => (
                default,
                Some(
                    Event::new(Severity::Alarm, c"InvalidAutoTagThrottlingValue")
                        .detail(c"Value", value),
                ),
            ),
            (Setting::Missing, _) => (default, None),
        };
        announcement
            .into_iter()
            .for_each(|event| self.host.report(event));
        self.state.borrow_mut().automation = automation;
        match (setting, publicity) {
            (Setting::Unknown(_) | Setting::Missing, Publicity::Pending) => {
                transaction.set(AUTOMATION, default.encoded())
            }
            (Setting::Specified(_), _) | (_, Publicity::Published) => Ok(()),
        }
    }

    fn rebuilt(&self, rows: &[Row], transaction: &C::Transaction) -> Result<Throttles, Fault> {
        rows.iter().try_fold(
            Throttles::new(self.knobs.automatic),
            |mut throttles, row| {
                let key = ThrottleKey::try_from(&row.key)?;
                let value = ThrottleValue::try_from(&row.value)
                    .map_err(|rejection| rejection.reported(&self.host))?;
                let now = self.host.now();
                let latest = now + value.duration;
                let is_relative = value.expiration == 0.0 || value.expiration > latest;
                let expiration = match is_relative {
                    true => latest,
                    false => value.expiration,
                };
                if is_relative {
                    let value = ThrottleValue {
                        expiration,
                        ..value
                    };
                    transaction.set(&row.key, &value.encoded())?;
                }
                if expiration > now {
                    let limit = TagLimit {
                        rate: value.rate,
                        expiration,
                    };
                    self.restore(&mut throttles, key, limit, value.cause);
                }
                Ok(throttles)
            },
        )
    }

    fn restore(
        &self,
        throttles: &mut Throttles,
        key: ThrottleKey,
        limit: TagLimit,
        cause: CauseCode,
    ) {
        let tag = self.cluster.tag(key.text);
        match key.origin {
            Origin::Automatic => {
                throttles.impose_automatically(&tag, limit, &self.host);
                match cause.known() {
                    Some(Cause::BusyRead | Cause::BusyWrite) => {}
                    Some(Cause::Unset) => self.host.report(
                        Event::new(Severity::Warning, c"UnsetTagThrottledReason")
                            .by(Reporter::Nobody),
                    ),
                    Some(Cause::Manual) | None => {
                        panic!("an automatic throttle has an automatic cause")
                    }
                }
            }
            Origin::Manual => {
                let urgency = key.urgency.expect("a manual throttle has a known priority");
                let previous = self.state.borrow().throttles.manual_limit(&tag, urgency);
                throttles.impose_manually(&tag, urgency, limit, previous, &self.host);
            }
        }
    }

    fn restrain(&self, busy: &BusyTag, cause: Cause) -> Option<Result<Operation<()>, Fault>> {
        let AutoKnobs {
            target_busyness,
            duration,
            ..
        } = self.knobs.automatic;
        let is_costly = busy.busyness > target_busyness && busy.rate > self.knobs.least_cost;
        let rate = is_costly.then(|| {
            self.state
                .borrow_mut()
                .throttles
                .adapt(&busy.tag, busy.busyness, &self.host)
        })??;
        Some(self.cluster.impose(Imposition {
            tag: &busy.tag,
            rate,
            duration,
            expiration: self.host.now() + duration,
            cause,
        }))
    }
}

enum Setting {
    Missing,
    Specified(Automation),
    Unknown(Bytes),
}

impl From<Option<Bytes>> for Setting {
    fn from(value: Option<Bytes>) -> Self {
        value.map_or(Self::Missing, |value| match value.as_ref() {
            b"0" => Self::Specified(Automation::Disabled),
            b"1" => Self::Specified(Automation::Enabled),
            _ => Self::Unknown(value),
        })
    }
}
