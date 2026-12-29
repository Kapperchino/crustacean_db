use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
    last_first::LastFirst,
};
use futures::future::pending;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Majority {
    pub replication: usize,
    pub anti_quorum: usize,
}

pub trait Assembly {
    fn calls(&self) -> Vec<Option<Operation<()>>>;
    fn suffices(&self, present: &[usize]) -> bool;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Undecided,
    Alive,
    Ended,
}

struct RollCall<'a, A> {
    assembly: &'a A,
    answers: LastFirst<Eventual<()>>,
    present: Vec<usize>,
}

impl<A: Assembly> RollCall<'_, A> {
    fn absent(&self) -> impl Iterator<Item = usize> {
        (0..self.answers.len()).filter(|member| !self.present.contains(member))
    }

    fn count(&mut self) -> Verdict {
        let arrived = self
            .absent()
            .filter(|member| matches!(self.answers[*member].outcome(), Some(Ok(()))));
        let arrived: Vec<usize> = arrived.collect();
        self.present.extend(arrived);
        let stopped = Some(&Err(Fault::genuine(ErrorCode::TLOG_STOPPED)));
        let ended = self
            .answers
            .iter()
            .any(|answer| answer.outcome() == stopped);
        match (self.assembly.suffices(&self.present), ended) {
            (true, _) => Verdict::Alive,
            (false, true) => Verdict::Ended,
            (false, false) => Verdict::Undecided,
        }
    }

    async fn news(&self) -> Result<(), Fault> {
        let silent = self.answers.iter().filter(|answer| !answer.is_settled());
        let silent: Vec<Eventual<()>> = silent.map(Eventual::concluded).collect();
        match silent.is_empty() {
            true => Err(Fault::violated("a silent log server can still answer")),
            false => Eventual::quorum(silent, 1).await,
        }
    }
}

async fn decided(assembly: &impl Assembly, majority: Majority) -> Result<Verdict, Fault> {
    let calls = assembly.calls();
    let reachable = calls.iter().flatten().count();
    let needed = reachable
        .checked_sub(majority.anti_quorum)
        .ok_or_else(|| Fault::violated("more log servers are reachable than may be missing"))?;
    let mut roll = RollCall {
        assembly,
        answers: calls
            .into_iter()
            .map(|call| call.map_or_else(|| Settler::default().eventual(), Eventual::launch))
            .collect(),
        present: Vec::new(),
    };
    Eventual::quorum(roll.answers.to_vec(), needed.min(majority.replication)).await?;
    let mut verdict = roll.count();
    while verdict == Verdict::Undecided {
        roll.news().await?;
        verdict = roll.count();
    }
    Ok(verdict)
}

pub async fn confirm(assembly: impl Assembly, majority: Majority) -> Result<(), Fault> {
    let verdict = decided(&assembly, majority).await?;
    drop(assembly);
    match verdict {
        Verdict::Ended => pending().await,
        Verdict::Alive | Verdict::Undecided => Ok(()),
    }
}
