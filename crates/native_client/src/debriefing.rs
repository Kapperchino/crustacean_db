use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    witness::witnessed,
};

const LONGEST_SILENCE: f64 = 1.0;
const LONG_COMMIT: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Committed,
    Failed(Fault),
    Untried,
}

impl Ending {
    pub fn label(self) -> &'static str {
        match self {
            Self::Committed => "Committed",
            Self::Failed(fault) => match fault.code {
                ErrorCode::COMMIT_UNKNOWN_RESULT
                | ErrorCode::OPERATION_CANCELLED
                | ErrorCode::TRANSACTION_TIMED_OUT => "Maybe committed",
                _ => "Not committed",
            },
            Self::Untried => "Uncommitted",
        }
    }
}

pub trait Debriefed: Host {
    fn attempt(&self) -> Option<Operation<()>>;
    fn publish(&self, ending: Ending);
}

pub async fn debrief(desk: impl Debriefed) -> Result<(), Fault> {
    match desk.attempt() {
        Some(attempt) => {
            witnessed(|fault| desk.publish(Ending::Failed(fault)), attempt).await?;
            desk.publish(Ending::Committed);
            Ok(())
        }
        None => {
            desk.publish(Ending::Untried);
            Err(Fault::genuine(ErrorCode::DEFAULT_ERROR_OR))
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Statement<'a> {
    pub label: &'a str,
    pub read_version: i64,
    pub commit_version: Option<i64>,
    pub error: Option<&'a str>,
}

impl Statement<'_> {
    pub fn line(&self, message: &str) -> String {
        let commit = self
            .commit_version
            .map_or_else(String::new, |version| format!(" cv={version}"));
        let error = self
            .error
            .map_or_else(String::new, |name| format!(" error={name}"));
        let Self {
            label,
            read_version,
            ..
        } = self;
        format!("[{label} rv={read_version}{commit}{error}] {message}\n")
    }
}

#[derive(Clone, Copy, Debug)]
pub struct LongRun<'a> {
    pub silence: f64,
    pub elapsed: f64,
    pub retries: i32,
    pub name: &'a [u8],
    pub failure: Option<&'a str>,
}

impl LongRun<'_> {
    pub fn warning(&self) -> Option<String> {
        let is_due = self.silence >= LONGEST_SILENCE
            || (self.failure.is_none() && self.elapsed > LONG_COMMIT);
        is_due.then(|| self.text())
    }

    fn text(&self) -> String {
        let name = match self.name {
            b"" => String::new(),
            name => format!(" in transaction '{}'", printable(name)),
        };
        let Self {
            elapsed, retries, ..
        } = self;
        let conclusion = self.failure.unwrap_or("committed");
        format!(
            "fdb WARNING: long transaction ({elapsed:.2}s elapsed{name}, {retries} retries, {conclusion})\n"
        )
    }
}

fn printable(text: &[u8]) -> String {
    text.iter()
        .map(|byte| match byte {
            b'\\' => "\\\\".to_owned(),
            b' '..=b'~' => char::from(*byte).to_string(),
            _ => format!("\\x{byte:02x}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uncertain_failures_may_have_committed() {
        let label = |code| Ending::Failed(Fault::genuine(code)).label();
        assert_eq!(label(ErrorCode::COMMIT_UNKNOWN_RESULT), "Maybe committed");
        assert_eq!(label(ErrorCode::NOT_COMMITTED), "Not committed");
        assert_eq!(Ending::Untried.label(), "Uncommitted");
    }

    #[test]
    fn statements_name_what_is_known() {
        let statement = Statement {
            label: "Committed",
            read_version: 7,
            commit_version: Some(9),
            error: None,
        };
        assert_eq!(statement.line("hello"), "[Committed rv=7 cv=9] hello\n");
        let failed = Statement {
            label: "Not committed",
            commit_version: None,
            error: Some("not_committed"),
            ..statement
        };
        assert_eq!(
            failed.line("hello"),
            "[Not committed rv=7 error=not_committed] hello\n"
        );
    }

    #[test]
    fn long_runs_are_reported_once_a_second_and_when_they_end() {
        let running = LongRun {
            silence: 0.5,
            elapsed: 3.125,
            retries: 4,
            name: b"a\x01",
            failure: Some("Transaction not committed"),
        };
        assert_eq!(running.warning(), None);
        let due = LongRun {
            silence: 1.0,
            ..running
        };
        assert_eq!(
            due.warning().as_deref(),
            Some(
                "fdb WARNING: long transaction (3.12s elapsed in transaction 'a\\x01', 4 retries, Transaction not committed)\n"
            )
        );
        let done = LongRun {
            name: b"",
            failure: None,
            ..running
        };
        assert_eq!(
            done.warning().as_deref(),
            Some("fdb WARNING: long transaction (3.12s elapsed, 4 retries, committed)\n")
        );
    }
}
