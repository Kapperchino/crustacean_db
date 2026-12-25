use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    NoMoreServers,
    OperationFailed,
    Contradiction,
    Displaced,
    RecoveryFailed,
    Restart,
}

impl Refusal {
    #[track_caller]
    pub fn contradiction(expectation: &str) -> Self {
        Fault::violated(expectation);
        Self::Contradiction
    }
}

impl From<Refusal> for Fault {
    fn from(refusal: Refusal) -> Self {
        Self::genuine(match refusal {
            Refusal::NoMoreServers => ErrorCode(1008),
            Refusal::OperationFailed => ErrorCode(1000),
            Refusal::Contradiction => ErrorCode::INTERNAL_ERROR,
            Refusal::Displaced => ErrorCode(1202),
            Refusal::RecoveryFailed => ErrorCode(1203),
            Refusal::Restart => ErrorCode(1218),
        })
    }
}
