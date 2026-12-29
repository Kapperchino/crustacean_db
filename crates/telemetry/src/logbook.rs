use bytes::Bytes;
use crustacean_backup::database::{Attempt, Dialect, Privilege, Transaction, persevere};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{ready, select_all},
};

use crate::{
    layout::{Layout, Topic, compressed},
    rules::{Identity, Recording, Rule, Rulebook},
};

const MOST_RULES: usize = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Signal {
    Added,
    Enabled,
    Reregistered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Stage {
    Unused,
    Idle,
    Recording,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Manner {
    Set,
    Append,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Bytes,
    pub value: Bytes,
    pub manner: Manner,
}

pub trait Appending: Transaction {
    fn append_if_fits(&self, key: &[u8], value: &[u8]) -> Result<(), Fault>;
}

pub trait Page: 'static {
    type Transaction: Appending;

    fn unfinished(&self) -> usize;
    fn resume(&self, index: usize, reader: &Self::Transaction) -> Operation<()>;
    fn entries(&self) -> Vec<Entry>;
}

pub trait Meter: 'static {
    type Page: Page;

    fn identity(&self) -> Identity;
    fn stage(&self) -> Stage;
    fn configure(&self, recording: Recording);
    fn flush(&self, space: &Bytes, address: &Bytes, roll: u64, page: &Self::Page);
    fn enroll(&self, space: &Bytes, address: &Bytes) -> Option<Vec<Bytes>>;
}

pub trait Meters: Hosted + 'static {
    type Page: Page;
    type Meter: Meter<Page = Self::Page>;

    fn address(&self) -> Option<Bytes>;
    fn opened(&self) -> Operation<()>;
    fn begin(&self, dialect: Dialect) -> <Self::Page as Page>::Transaction;
    fn begin_untraced(&self, dialect: Dialect) -> <Self::Page as Page>::Transaction {
        self.begin(dialect)
    }
    fn discard_unbound(&self, dialect: Dialect);
    fn blank(&self) -> Self::Page;
    fn meters(&self) -> Vec<Self::Meter>;
    fn signal(&self, signal: Signal) -> Operation<()>;
    fn rolls(&self) -> usize;
    fn next_roll(&self) -> Option<u64>;
    fn catch_up(&self);
}

struct Logbook<M> {
    meters: M,
    layout: Layout,
    address: Bytes,
}

async fn first<const N: usize>(candidates: [Operation<()>; N]) -> Result<(), Fault> {
    let (outcome, _, _) = select_all(candidates).await;
    outcome
}

pub async fn keep<M: Meters>(meters: M, space: Bytes) -> Result<(), Fault> {
    match space.is_empty() {
        true => {
            meters.report(
                Event::new(Severity::Alarm, c"TDMetricsRefusingEmptyPrefix").by(Reporter::Nobody),
            );
            Ok(())
        }
        false => {
            let mut address = meters.address();
            while address.is_none() {
                meters.pause(1.0, Priority::DEFAULT_DELAY).await?;
                address = meters.address();
            }
            let logbook = Logbook {
                meters,
                layout: Layout::new(space),
                address: address.unwrap_or_default(),
            };
            logbook.run().await
        }
    }
}

impl<M: Meters> Logbook<M> {
    async fn run(&self) -> Result<(), Fault> {
        let work = async {
            self.meters.opened().await?;
            let duties = [
                self.follow_rules().boxed_local(),
                self.write_pages().boxed_local(),
                self.enroll_meters().boxed_local(),
            ];
            let (outcome, _, _) = select_all(duties).await;
            outcome
        };
        work.await.inspect_err(|fault| self.stop(*fault))
    }

    fn stop(&self, fault: Fault) {
        match fault.code {
            ErrorCode::OPERATION_CANCELLED => {}
            _ => {
                let meters = self.meters.meters();
                meters
                    .iter()
                    .for_each(|meter| meter.configure(Recording::Off));
                self.meters.report(
                    Event::new(Severity::Alarm, c"TDMetricsStopped")
                        .by(Reporter::Nobody)
                        .because(fault),
                );
            }
        }
    }

    async fn follow_rules(&self) -> Result<(), Fault> {
        let transaction = self.meters.begin(Dialect::ReadsItsWrites);
        loop {
            let added = self.meters.signal(Signal::Added);
            let work = self.apply_rules(&transaction, added);
            match Attempt::on(&transaction).settle(work).await {
                Ok(()) => {}
                Err(fault) => transaction.recover(fault).await?,
            }
        }
    }

    async fn apply_rules(
        &self,
        transaction: &impl Transaction,
        added: Operation<()>,
    ) -> Result<(), Fault> {
        transaction.claim(Privilege::SystemKeys)?;
        let rows = transaction.scan(&self.layout.rules(), MOST_RULES).await?;
        let rules = rows
            .every()
            .iter()
            .map(|row| Rule::parsed(&self.layout.rule_number(&row.key), &row.value))
            .collect::<Result<Vec<_>, _>>()?;
        let rulebook = Rulebook::from(rules);
        self.meters.meters().iter().for_each(|meter| {
            meter.configure(Recording::Off);
            meter.configure(rulebook.ruling(&meter.identity(), &self.address));
        });
        let changed = transaction.watch(&self.layout.changed(Topic::Rules));
        transaction.commit().await?;
        first([changed, added]).await?;
        transaction.reset()
    }

    async fn write_pages(&self) -> Result<(), Fault> {
        self.meters.discard_unbound(Dialect::ReadsItsWrites);
        self.meters.discard_unbound(Dialect::Native);
        loop {
            let page = self.meters.blank();
            let stage = self.flush(&page);
            self.finish(&page).await?;
            let next = self.next_page(stage);
            let writer = self.meters.begin_untraced(Dialect::Native);
            persevere(&writer, &[Privilege::SystemKeys], async |writer| {
                page.entries()
                    .iter()
                    .try_for_each(|entry| match entry.manner {
                        Manner::Set => writer.set(&entry.key, &entry.value),
                        Manner::Append => writer.append_if_fits(&entry.key, &entry.value),
                    })?;
                writer.commit().await
            })
            .await?;
            next.await?;
        }
    }

    fn flush(&self, page: &M::Page) -> Stage {
        let roll = self.meters.next_roll();
        let time = roll.unwrap_or(u64::MAX);
        let stages = self.meters.meters().into_iter().map(|meter| {
            match meter.stage() {
                Stage::Unused => {}
                Stage::Idle | Stage::Recording => {
                    meter.flush(self.layout.space(), &self.address, time, page);
                }
            }
            meter.stage()
        });
        let stage = stages.fold(Stage::Idle, |known, stage| match stage {
            Stage::Recording => Stage::Recording,
            Stage::Unused | Stage::Idle => known,
        });
        match roll {
            Some(_) => {}
            None => self.meters.catch_up(),
        }
        stage
    }

    async fn finish(&self, page: &M::Page) -> Result<(), Fault> {
        let reader = self.meters.begin_untraced(Dialect::ReadsItsWrites);
        let mut unfinished: Vec<usize> = (0..page.unfinished()).collect();
        while !unfinished.is_empty() {
            let resumed: Vec<_> = unfinished
                .iter()
                .map(|index| (*index, page.resume(*index, &reader)))
                .collect();
            let mut failures = Vec::new();
            for (index, operation) in resumed {
                failures.extend(operation.await.err().map(|fault| (index, fault)));
            }
            if let Some((_, fault)) = failures.last() {
                reader.recover(*fault).await?;
            }
            unfinished = failures.into_iter().map(|(index, _)| index).collect();
        }
        Ok(())
    }

    fn next_page(&self, stage: Stage) -> Operation<()> {
        match self.meters.rolls() {
            0 => {
                let enabled = self.meters.signal(Signal::Enabled);
                match stage {
                    Stage::Recording => {
                        let pause = self.meters.pause(1.0, Priority::DEFAULT_DELAY);
                        first([enabled, pause]).boxed_local()
                    }
                    Stage::Unused | Stage::Idle => enabled,
                }
            }
            _ => ready(Ok(())).boxed_local(),
        }
    }

    async fn enroll_meters(&self) -> Result<(), Fault> {
        self.meters.discard_unbound(Dialect::Native);
        let mut address = Some(self.layout.address(&self.address));
        loop {
            let reregistered = self.meters.signal(Signal::Reregistered);
            let added = self.meters.signal(Signal::Added);
            let fields = self.enrolled();
            let address = address.take();
            let topics: &[Topic] = match (fields.is_empty(), &address) {
                (true, None) => &[],
                (true, Some(_)) => &[Topic::Enumerations],
                (false, _) => &[Topic::Enumerations, Topic::Fields],
            };
            let changed = topics.iter().map(|topic| self.layout.changed(*topic));
            let keys: Vec<Bytes> = fields.into_iter().chain(address).chain(changed).collect();
            let writer = self.meters.begin_untraced(Dialect::Native);
            persevere(&writer, &[Privilege::SystemKeys], async |writer| {
                let time = compressed(self.meters.now() as i64);
                keys.iter().try_for_each(|key| writer.set(key, &time))?;
                writer.commit().await
            })
            .await?;
            first([reregistered, added]).await?;
        }
    }

    fn enrolled(&self) -> Vec<Bytes> {
        let meters = self.meters.meters().into_iter();
        meters
            .filter_map(|meter| {
                let fields = meter.enroll(self.layout.space(), &self.address)?;
                let kind = self.layout.kind(&meter.identity());
                Some(fields.into_iter().chain([kind]))
            })
            .flatten()
            .collect()
    }
}
