use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_status::reading::Unreadable;

pub trait Notebook: Host {
    fn note(&self, name: &str, description: &str);
    fn lacks(&self, reason: &str);
    fn explain(&self, fault: &Fault) -> String;

    fn gives_up_on(&self, subject: &str, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            _ => {
                self.lacks(&format!("{subject} ({}).", self.explain(&fault)));
                Ok(())
            }
        }
    }

    fn forgives(&self, reason: &str, outcome: Result<(), Fault>) -> Result<(), Fault> {
        match outcome {
            Err(fault) if fault.code != ErrorCode::OPERATION_CANCELLED => {
                self.lacks(reason);
                Ok(())
            }
            settled => settled,
        }
    }

    fn insists(&self, lapse: Option<Unreadable>) -> Result<(), Fault> {
        match lapse {
            None => Ok(()),
            Some(unreadable) => {
                let code = unreadable.code();
                let notice = unreadable.into_notice();
                notice.into_iter().for_each(|notice| self.report(notice));
                Err(Fault::genuine(code))
            }
        }
    }
}
