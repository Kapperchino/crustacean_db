use crustacean_wire::interface::worker::ProcessClass;

use crate::class::Class;

const ISSUE: &str = "commit_proxy_cannot_encrypt";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Trade {
    #[default]
    Offered,
    Withdrawn,
}

impl Trade {
    pub fn class(self, class: ProcessClass) -> ProcessClass {
        match self {
            Self::Offered => class,
            Self::Withdrawn => Class::Coordinator.chosen(),
        }
    }

    pub fn issue(self) -> Option<&'static str> {
        match self {
            Self::Offered => None,
            Self::Withdrawn => Some(ISSUE),
        }
    }
}
