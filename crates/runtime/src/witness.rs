use crate::fault::Fault;

enum Stage {
    Running,
    Settled,
}

struct Watch<F: Fn(Fault)> {
    tell: F,
    stage: Stage,
}

impl<F: Fn(Fault)> Drop for Watch<F> {
    fn drop(&mut self) {
        match self.stage {
            Stage::Running => (self.tell)(Fault::CANCELLED),
            Stage::Settled => {}
        }
    }
}

pub async fn witnessed<T>(
    tell: impl Fn(Fault),
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let mut watch = Watch {
        tell,
        stage: Stage::Running,
    };
    let outcome = work.await;
    watch.stage = Stage::Settled;
    outcome.inspect_err(|fault| (watch.tell)(*fault))
}
