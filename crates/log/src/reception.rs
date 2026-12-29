use std::ops::ControlFlow;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, next_call, serve},
    fault::Fault,
    host::Operation,
};

use crate::{
    recruit::Commission,
    rejoining::{Listing, Primacy},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    News,
    PeekStream,
    Peek,
    Pop,
    Commit,
    Lock,
    QueuingMetrics,
    Confirmation,
    PopsDisabled,
    PopsEnabled,
    RecoveryVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Answer {
    Granted,
    Stopped,
}

impl From<Commission> for Answer {
    fn from(commission: Commission) -> Self {
        match commission {
            Commission::Open => Self::Granted,
            Commission::Stopped => Self::Stopped,
        }
    }
}

pub trait Reception: 'static {
    fn listen(&self, call: Call) -> Operation<()>;
    fn primacy(&self) -> Primacy;
    fn commission(&self) -> Commission;

    fn follow_news(&self);
    fn enrolment(&self) -> Listing;
    fn join_log_system(&self) -> Result<(), Fault>;
    fn leave_log_system(&self);
    fn pop_routers(&self);
    fn end_epoch(&self);

    fn stream(&self);
    fn peek(&self);
    fn pop(&self);
    fn commit(&self);
    fn refuse_commit(&self);
    fn lock(&self);
    fn measure_queue(&self);
    fn confirm(&self, answer: Answer);
    fn disable_pops(&self);
    fn enable_pops(&self);
    fn set_recovery_version(&self);
}

pub async fn receive(reception: impl Reception) -> Result<(), Fault> {
    serve(&Desk(reception)).await
}

struct Desk<R>(R);

impl<R: Reception> Duty for Desk<R> {
    type Call = Call;

    const CALLS: &'static [Call] = &[
        Call::News,
        Call::PeekStream,
        Call::Peek,
        Call::Pop,
        Call::Commit,
        Call::Lock,
        Call::QueuingMetrics,
        Call::Confirmation,
        Call::PopsDisabled,
        Call::PopsEnabled,
        Call::RecoveryVersion,
    ];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        let reception = &self.0;
        match call {
            Call::News => self.adopt_news()?,
            Call::PeekStream => reception.stream(),
            Call::Peek => reception.peek(),
            Call::Pop => reception.pop(),
            Call::Commit => self.commit()?,
            Call::Lock => reception.lock(),
            Call::QueuingMetrics => reception.measure_queue(),
            Call::Confirmation => reception.confirm(reception.commission().into()),
            Call::PopsDisabled => reception.disable_pops(),
            Call::PopsEnabled => reception.enable_pops(),
            Call::RecoveryVersion => self.set_recovery_version()?,
        }
        Ok(ControlFlow::Continue(()))
    }
}

impl<R: Reception> Desk<R> {
    fn adopt_news(&self) -> Result<(), Fault> {
        let reception = &self.0;
        reception.follow_news();
        match (reception.enrolment(), reception.primacy()) {
            (Listing::Missing, _) => reception.leave_log_system(),
            (Listing::Listed, Primacy::Primary) => reception.join_log_system()?,
            (Listing::Listed, Primacy::Remote) => {
                reception.join_log_system()?;
                reception.pop_routers();
                match reception.commission() {
                    Commission::Open => {}
                    Commission::Stopped => reception.end_epoch(),
                }
            }
        }
        Ok(())
    }

    fn commit(&self) -> Result<(), Fault> {
        match (self.0.primacy(), self.0.commission()) {
            (Primacy::Remote, _) => Err(Fault::violated("only primary logs take commits")),
            (Primacy::Primary, Commission::Open) => {
                self.0.commit();
                Ok(())
            }
            (Primacy::Primary, Commission::Stopped) => {
                self.0.refuse_commit();
                Ok(())
            }
        }
    }

    fn set_recovery_version(&self) -> Result<(), Fault> {
        match self.0.commission() {
            Commission::Open => Err(Fault::violated(
                "a log is stopped before it learns the recovery version",
            )),
            Commission::Stopped => {
                self.0.set_recovery_version();
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encryption {
    Unknown,
    Agreed,
    Contradicted,
}

pub trait EncryptionDesk: 'static {
    fn prepare(&self);
    fn news(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn report_answer(&self);
    fn report_failure(&self, fault: &Fault);
    fn encryption(&self) -> Encryption;
    fn report_contradiction(&self);
    fn adopt(&self) -> Operation<()>;
    fn report_adopted(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Inquiry {
    News,
    Answer,
}

pub async fn check_encryption(desk: impl EncryptionDesk) -> Result<(), Fault> {
    let mut heard = Inquiry::News;
    while heard == Inquiry::News {
        desk.prepare();
        let listen = |inquiry| match inquiry {
            Inquiry::News => desk.news(),
            Inquiry::Answer => desk.ask(),
        };
        let (inquiry, outcome) = next_call(&[Inquiry::News, Inquiry::Answer], listen).await;
        outcome.inspect_err(|fault| match fault.code {
            ErrorCode::OPERATION_CANCELLED => {}
            _ => desk.report_failure(fault),
        })?;
        heard = inquiry;
    }
    desk.report_answer();
    match desk.encryption() {
        Encryption::Agreed => Ok(()),
        Encryption::Contradicted => {
            desk.report_contradiction();
            Err(Fault::violated("a log and its cluster agree on encryption"))
        }
        Encryption::Unknown => {
            desk.adopt().await?;
            desk.report_adopted();
            Ok(())
        }
    }
}
