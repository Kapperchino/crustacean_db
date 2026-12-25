use crustacean_coordination::ask::Reply;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setback {
    Refused(Fault),
    Failed(Fault),
}

impl Setback {
    pub const fn refused(code: ErrorCode) -> Self {
        Self::Refused(Fault::genuine(code))
    }
}

impl From<Fault> for Setback {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

pub fn deliver<A>(reply: Reply<A>, outcome: Result<A, Setback>) -> Result<(), Fault> {
    match outcome {
        Ok(answer) => {
            reply.answer(answer);
            Ok(())
        }
        Err(Setback::Refused(fault)) => {
            reply.refuse(fault);
            Ok(())
        }
        Err(Setback::Failed(fault)) => Err(fault),
    }
}
