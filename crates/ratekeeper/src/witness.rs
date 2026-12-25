use crustacean_runtime::{assertion::asserting, event::Event, fault::Fault, host::Host};

enum Ending {
    Interrupted,
    Failed(Fault),
    Finished,
}

struct Witness<'a, H: Host> {
    host: &'a H,
    describe: fn(Fault) -> Event,
    ending: Ending,
}

impl<H: Host> Drop for Witness<'_, H> {
    fn drop(&mut self) {
        let fault = match self.ending {
            Ending::Finished => None,
            Ending::Failed(fault) => Some(fault),
            Ending::Interrupted => Some(Fault::CANCELLED),
        };
        fault
            .map(self.describe)
            .into_iter()
            .for_each(|event| self.host.report(event));
    }
}

pub async fn witnessed<T>(
    host: &impl Host,
    describe: fn(Fault) -> Event,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let mut witness = Witness {
        host,
        describe,
        ending: Ending::Interrupted,
    };
    let outcome = asserting(work).await;
    witness.ending = match &outcome {
        Ok(_) => Ending::Finished,
        Err(fault) => Ending::Failed(*fault),
    };
    outcome
}
