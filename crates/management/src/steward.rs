use crustacean_backup::uid::Uid;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use futures::{future::Either, future::select};

pub trait Steward {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn presence(&self) -> Presence;
    fn changed(&self) -> Operation<()>;
    fn recover(&self) -> Operation<()>;
    fn audit(&self) -> Operation<Uid>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Known,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Audit {
    Trigger { kind: i32, range: KeyRange },
    Cancel { kind: i32, id: Uid },
}

pub async fn force_recovery(steward: &impl Steward) -> Result<(), Fault> {
    while let Attention::Elsewhere = recover_once(steward).await? {}
    Ok(())
}

enum Attention {
    Served,
    Elsewhere,
}

async fn recover_once(steward: &impl Steward) -> Result<Attention, Fault> {
    let recovered = async {
        match steward.presence() {
            Presence::Known => steward.recover().await,
            Presence::Unknown => std::future::pending().await,
        }
    };
    let changed = async { steward.changed().await };
    match select(Box::pin(recovered), Box::pin(changed)).await {
        Either::Left((recovered, _)) => recovered.map(|()| Attention::Served),
        Either::Right((changed, _)) => changed.map(|()| Attention::Elsewhere),
    }
}

impl Audit {
    pub async fn request(&self, steward: &impl Steward) -> Result<Uid, Fault> {
        let host = steward.host();
        let Stages {
            asked,
            begun,
            ended,
            failed,
        } = self.stages();
        host.report(self.described(Event::new(Severity::Verbose, asked), None));
        let audited = async {
            while steward.presence() == Presence::Unknown {
                steward.changed().await?;
            }
            host.report(self.described(Event::new(Severity::Verbose, begun), None));
            let audited = steward.audit().await?;
            match self {
                Self::Cancel { id, .. } if *id != audited => {
                    Err(Fault::violated("the audit that was named is cancelled"))
                }
                _ => Ok(audited),
            }
        };
        audited
            .await
            .inspect(|id| {
                let event = Event::new(Severity::Verbose, ended);
                host.report(self.described(event, Some(*id)));
            })
            .inspect_err(|fault| {
                let event = Event::info(failed).because(*fault);
                host.report(self.described(event, Some(Uid::default())));
            })
    }

    fn stages(&self) -> Stages {
        match self {
            Self::Trigger { .. } => Stages {
                asked: c"ManagementAPIAuditStorageTrigger",
                begun: c"ManagementAPIAuditStorageBegin",
                ended: c"ManagementAPIAuditStorageEnd",
                failed: c"ManagementAPIAuditStorageError",
            },
            Self::Cancel { .. } => Stages {
                asked: c"ManagementAPICancelAuditStorageTrigger",
                begun: c"ManagementAPICancelAuditStorageBegin",
                ended: c"ManagementAPICancelAuditStorageEnd",
                failed: c"ManagementAPICancelAuditStorageError",
            },
        }
    }

    fn described(&self, event: Event, found: Option<Uid>) -> Event {
        match (self, found) {
            (Self::Trigger { kind, range }, None) => event
                .detail(c"AuditType", i64::from(*kind))
                .detail(c"Range", range),
            (Self::Trigger { kind, range }, Some(id)) => event
                .detail(c"AuditType", i64::from(*kind))
                .detail(c"Range", range)
                .detail(c"AuditID", id.to_string()),
            (Self::Cancel { kind, id }, _) => event
                .detail(c"AuditType", i64::from(*kind))
                .detail(c"AuditID", id.to_string()),
        }
    }
}

struct Stages {
    asked: &'static std::ffi::CStr,
    begun: &'static std::ffi::CStr,
    ended: &'static std::ffi::CStr,
    failed: &'static std::ffi::CStr,
}
