#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hint {
    Given,
    Omitted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    Usage,
    Help,
    DeveloperHelp,
    Version,
    BuildFlags,
    CodeProbes(String),
    Unstartable(String),
    Refused { complaint: String, hint: Hint },
}

impl Stop {
    pub fn refused(complaint: impl Into<String>) -> Self {
        Self::Refused {
            complaint: complaint.into(),
            hint: Hint::Omitted,
        }
    }

    pub fn misused(complaint: impl Into<String>) -> Self {
        Self::Refused {
            complaint: complaint.into(),
            hint: Hint::Given,
        }
    }
}
