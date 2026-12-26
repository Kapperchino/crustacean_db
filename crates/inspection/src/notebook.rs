use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Host};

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
}
