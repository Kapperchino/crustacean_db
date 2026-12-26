use bytes::Bytes;
use crustacean_core::error::ErrorCode;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Watched {
    pub value: Option<Bytes>,
    pub version: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Meeting {
    Start,
    Join,
    JoinAsNewest,
    Replace,
    Compare,
    AlreadyChanged,
}

impl Watched {
    pub fn meet(&self, held: Option<&Self>) -> Meeting {
        match held {
            None => Meeting::Start,
            Some(held) => match (held.value == self.value, self.version.cmp(&held.version)) {
                (true, std::cmp::Ordering::Greater) => Meeting::JoinAsNewest,
                (true, _) => Meeting::Join,
                (false, std::cmp::Ordering::Greater) => Meeting::Replace,
                (false, std::cmp::Ordering::Equal) => Meeting::Compare,
                (false, std::cmp::Ordering::Less) => Meeting::AlreadyChanged,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    Moved,
    Overloaded,
    TimedOut,
    Fatal,
}

impl From<ErrorCode> for Trouble {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => Self::Moved,
            ErrorCode::WATCH_CANCELLED | ErrorCode::PROCESS_BEHIND => Self::Overloaded,
            ErrorCode::TIMED_OUT => Self::TimedOut,
            _ => Self::Fatal,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Watched,
    Abandoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Deliver,
    Discard,
    AskAgain,
}

impl Outcome {
    pub fn of_reply(replied: i64, held: i64, audience: Audience) -> Self {
        match (replied >= held, audience) {
            (true, _) => Self::Deliver,
            (false, Audience::Abandoned) => Self::Discard,
            (false, Audience::Watched) => Self::AskAgain,
        }
    }

    pub fn of_error(code: ErrorCode, audience: Audience) -> Self {
        match (audience, code) {
            (Audience::Abandoned, _) => Self::Discard,
            (Audience::Watched, ErrorCode::FUTURE_VERSION) => Self::AskAgain,
            (Audience::Watched, _) => Self::Deliver,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn watched(value: &'static str, version: i64) -> Watched {
        Watched {
            value: Some(Bytes::from_static(value.as_bytes())),
            version,
        }
    }

    #[test]
    fn a_watch_meets_the_one_that_is_held() {
        let held = watched("a", 5);
        let cases = [
            (watched("a", 4), Meeting::Join),
            (watched("a", 6), Meeting::JoinAsNewest),
            (watched("b", 6), Meeting::Replace),
            (watched("b", 5), Meeting::Compare),
            (watched("b", 4), Meeting::AlreadyChanged),
        ];
        cases
            .into_iter()
            .for_each(|(watch, meeting)| assert_eq!(watch.meet(Some(&held)), meeting));
        assert_eq!(held.meet(None), Meeting::Start);
    }
}
