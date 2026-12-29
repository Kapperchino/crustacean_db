use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation, Setting},
};

use super::{
    Domain, Encryption,
    clock::{Breath, Clock},
    effects::{Effects, Lock, Tenancy, commits},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Nothing,
    Point,
    Range,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Envelope {
    Open,
    Sealed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Space {
    Data,
    System,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Picked {
    pub kind: Kind,
    pub envelope: Envelope,
    pub space: Space,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backup {
    Idle,
    Running,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interest {
    Ignored,
    Recorded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
    More,
    Finished,
}

pub trait Writing: Effects {
    fn longest_breath(&self) -> i64;
    fn mutations(&self, transaction: usize) -> usize;
    fn open_transaction(&self, transaction: usize) -> Result<(), Fault>;
    fn pick(&self, transaction: usize, position: usize) -> Result<Picked, Fault>;
    fn address(&self);
    fn charge(&self, transaction: usize, position: usize);
    fn close_transaction(&self, transaction: usize);
    fn write_open(&self);
    fn check_sealed(&self) -> Operation<()>;
    fn write_sealed(&self);
    fn domain(&self) -> Domain;
    fn seal(&self, domain: Domain) -> Result<(), Fault>;
    fn backup(&self) -> Backup;
    fn interest(&self) -> Interest;
    fn back_up_whole(&self) -> Result<(), Fault>;
    fn back_up_clips(&self) -> Result<(), Fault>;
    fn backup_logs(&self) -> usize;
    fn begin_backup_logs(&self);
    fn open_backup_log(&self);
    fn backup_tail(&self) -> Tail;
    fn copy_backup_block(&self) -> i64;
    fn close_backup_log(&self);
    fn add_idempotency_ids(&self) -> Result<(), Fault>;
    fn expired_ids(&self) -> usize;
    fn pick_expired(&self, position: usize) -> Picked;
    fn forget_expired(&self);
    fn finish_writing(&self, written: Written);
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Written {
    pub mutations: i64,
    pub bytes: i64,
}

pub async fn assign(
    batch: &impl Writing,
    clock: &Clock<'_, impl Host>,
    lock: Lock,
) -> Result<Written, Fault> {
    let mut breath = Breath::new(batch.longest_breath());
    let mut written = Written::default();
    let committed = (0..batch.size()).filter(|index| commits(batch, lock, *index));
    for transaction in committed {
        batch.open_transaction(transaction)?;
        let owner = owner(batch, transaction);
        for position in 0..batch.mutations(transaction) {
            breath.draw(clock).await?;
            let picked = batch.pick(transaction, position)?;
            written.mutations += 1;
            written.bytes += picked.bytes;
            breath.take(picked.bytes);
            match (picked.kind, batch.tenancy()) {
                (Kind::Nothing, Tenancy::Required) => {}
                (Kind::Nothing, Tenancy::Lenient) => {
                    Err(Fault::violated("only required tenants empty a mutation"))?;
                }
                (Kind::Point | Kind::Range, _) => {
                    batch.address();
                    batch.charge(transaction, position);
                    write(batch, owner, picked).await?;
                    back_up(batch, picked)?;
                }
            }
        }
        batch.close_transaction(transaction);
    }
    Ok(written)
}

fn owner(batch: &impl Writing, transaction: usize) -> Domain {
    let tenant = batch.tenant(transaction).unwrap_or(Domain::UNKNOWN);
    match (batch.encryption(), tenant) {
        (Encryption::ClusterAware, Domain::SYSTEM) => Domain::SYSTEM,
        (Encryption::ClusterAware, _) => Domain::DEFAULT,
        (Encryption::DomainAware | Encryption::Disabled, tenant) => tenant,
    }
}

async fn write(batch: &impl Writing, owner: Domain, picked: Picked) -> Result<(), Fault> {
    match (batch.encryption(), picked.envelope) {
        (Encryption::Disabled, _) => {
            batch.write_open();
            Ok(())
        }
        (_, Envelope::Sealed) => {
            match batch.host().setting() {
                Setting::Simulated => batch.check_sealed().await?,
                Setting::Real => {}
            }
            batch.write_sealed();
            Ok(())
        }
        (_, Envelope::Open) => batch.seal(match owner {
            Domain::UNKNOWN => batch.domain(),
            owner => owner,
        }),
    }
}

fn back_up(batch: &impl Writing, picked: Picked) -> Result<(), Fault> {
    match batch.backup() {
        Backup::Idle => Ok(()),
        Backup::Running => match batch.interest() {
            Interest::Ignored => Ok(()),
            Interest::Recorded => match (picked.kind, batch.tenancy(), picked.space) {
                (Kind::Range, Tenancy::Lenient, _) | (Kind::Range, _, Space::System) => {
                    batch.back_up_clips()
                }
                _ => batch.back_up_whole(),
            },
        },
    }
}

pub async fn write_backup_logs(
    batch: &impl Writing,
    clock: &Clock<'_, impl Host>,
) -> Result<(), Fault> {
    let logs = match batch.backup() {
        Backup::Idle => 0,
        Backup::Running => batch.backup_logs(),
    };
    if logs > 0 {
        batch.begin_backup_logs();
    }
    let mut breath = Breath::new(batch.longest_breath());
    for _ in 0..logs {
        batch.open_backup_log();
        while batch.backup_tail() == Tail::More {
            breath.draw(clock).await?;
            breath.take(batch.copy_backup_block());
        }
        batch.close_backup_log();
    }
    Ok(())
}

pub async fn write_idempotency_ids(batch: &impl Writing) -> Result<(), Fault> {
    batch.add_idempotency_ids()?;
    for position in 0..batch.expired_ids() {
        let picked = batch.pick_expired(position);
        write(batch, Domain::SYSTEM, picked).await?;
    }
    batch.forget_expired();
    Ok(())
}
