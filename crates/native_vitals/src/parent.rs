use std::{future::pending, os::unix::process::parent_id};

use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};

const CHECK_SECONDS: f64 = 1.0;
const FAREWELL: &str = "Parent process exited";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Parent {
    #[default]
    Unwatched,
    Watched(i64),
}

impl Parent {
    fn is_gone(self) -> bool {
        match self {
            Self::Unwatched => false,
            Self::Watched(id) => i64::from(parent_id()) != id,
        }
    }

    pub async fn lost(self, host: impl Host) -> Result<(), Fault> {
        if self == Self::Unwatched {
            pending::<()>().await;
        }
        host.pause(CHECK_SECONDS, Priority::DEFAULT_DELAY).await?;
        while !self.is_gone() {
            host.pause(CHECK_SECONDS, Priority::DEFAULT_DELAY).await?;
        }
        eprintln!("ERROR: {FAREWELL}");
        let event = Event::error(c"ParentProcessExited").unnamed();
        host.report(event.detail(c"Message", FAREWELL));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_watched_parent_can_be_lost() {
        assert!(!Parent::Unwatched.is_gone());
        assert!(!Parent::Watched(parent_id().into()).is_gone());
        assert!(Parent::Watched(-1).is_gone());
    }
}
