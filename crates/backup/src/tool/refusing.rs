use crustacean_runtime::fault::Fault;

use crate::{
    file::{
        agency::{DUPLICATE, UNNEEDED},
        timekeeping::UNDATED,
    },
    tool::console::Console,
};

pub const FAILED: Fault = UNDATED;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    SubmitBackup,
    SubmitReplica,
    SwitchReplica,
    AbortBackup,
    AbortReplica,
    DiscontinueBackup,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    Cancelled,
    Failed,
    Duplicate,
    Unneeded,
    Else,
}

impl From<Fault> for Cause {
    fn from(fault: Fault) -> Self {
        [
            (Fault::CANCELLED, Self::Cancelled),
            (FAILED, Self::Failed),
            (DUPLICATE, Self::Duplicate),
            (UNNEEDED, Self::Unneeded),
        ]
        .into_iter()
        .find(|(known, _)| known.code == fault.code)
        .map_or(Self::Else, |(_, cause)| cause)
    }
}

impl Command {
    pub fn refuse(self, console: &impl Console, tag: &str, fault: Fault) -> Fault {
        match (Cause::from(fault), self) {
            (Cause::Cancelled, _) => fault,
            (cause, command) => {
                let reason = command.reason(cause, tag);
                let reason = reason.unwrap_or_else(|| console.reason(fault));
                console.complain(&format!("ERROR: {reason}\n"));
                match command {
                    Self::SubmitBackup | Self::SubmitReplica | Self::SwitchReplica => FAILED,
                    _ => fault,
                }
            }
        }
    }

    fn reason(self, cause: Cause, tag: &str) -> Option<String> {
        match (self, cause) {
            (Self::Other, _) => None,
            (Self::DiscontinueBackup, Cause::Failed) => {
                Some("An encounter was error during submission".into())
            }
            (_, Cause::Failed) => Some("An error was encountered during submission".into()),
            (Self::SubmitBackup, Cause::Duplicate) => {
                Some(format!("A backup is already running on tag `{tag}'"))
            }
            (Self::SubmitReplica | Self::SwitchReplica, Cause::Duplicate) => {
                Some(format!("A DR is already running on tag `{tag}'"))
            }
            (Self::DiscontinueBackup, Cause::Duplicate) => {
                Some(format!("The backup on tag `{tag}' is already discontinued"))
            }
            (Self::AbortBackup, Cause::Unneeded) => {
                Some(format!("A backup was not running on tag `{tag}'"))
            }
            (Self::AbortReplica, Cause::Unneeded) => {
                Some(format!("A DR was not running on tag `{tag}'"))
            }
            (Self::DiscontinueBackup, Cause::Unneeded) => {
                Some(format!("A backup in not running on tag `{tag}'"))
            }
            _ => None,
        }
    }
}
