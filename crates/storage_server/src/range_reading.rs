use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};

const MOST_RETRIES: u32 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Streamed,
    Paged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Part,
    Rest,
}

pub trait RangeReading: 'static {
    fn method(&self) -> Method;
    fn stream(&self) -> Operation<()>;
    fn read(&self) -> Operation<()>;
    fn send(&self) -> Extent;
    fn finish(&self);
    fn fail(&self, fault: &Fault);
}

pub async fn read_range(reading: impl RangeReading) -> Result<(), Fault> {
    match reading.method() {
        Method::Streamed => reading.stream().await,
        Method::Paged => {
            let outcome = read_pages(&reading).await;
            match &outcome {
                Ok(()) => reading.finish(),
                Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => {}
                Err(fault) => reading.fail(fault),
            }
            outcome
        }
    }
}

async fn read_pages(reading: &impl RangeReading) -> Result<(), Fault> {
    let mut extent = Extent::Part;
    while extent == Extent::Part {
        reading.read().await?;
        extent = reading.send();
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    Gaps,
    Everything,
}

pub trait GranuleReading: 'static {
    fn list(&self) -> Operation<()>;
    fn listed(&self) -> usize;
    fn recover(&self, fault: &Fault) -> Operation<()>;
    fn coverage(&self) -> Coverage;
    fn read(&self, granule: usize) -> Operation<()>;
    fn send(&self, granule: usize, extent: Extent) -> Result<(), Fault>;
    fn finish(&self);
    fn fail(&self, fault: &Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Open,
    Closed,
}

struct Import<R: GranuleReading> {
    reading: R,
    stage: Stage,
}

pub async fn read_granules(reading: impl GranuleReading) -> Result<(), Fault> {
    let mut import = Import {
        reading,
        stage: Stage::Open,
    };
    let outcome = import.run().await;
    import.close(outcome);
    Ok(())
}

impl<R: GranuleReading> Import<R> {
    async fn run(&self) -> Result<(), Fault> {
        self.list().await?;
        match self.reading.coverage() {
            Coverage::Gaps => Err(Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD)),
            Coverage::Everything => self.read_all().await,
        }
    }

    async fn list(&self) -> Result<(), Fault> {
        let mut retries = 0;
        let mut listed = self.reading.list().await;
        while let (Err(fault), 0..MOST_RETRIES) = (&listed, retries) {
            self.reading.recover(fault).await?;
            retries += 1;
            listed = self.reading.list().await;
        }
        listed
    }

    async fn read_all(&self) -> Result<(), Fault> {
        let granules = self.reading.listed();
        for granule in 0..granules {
            self.reading.read(granule).await?;
            let extent = match granule + 1 == granules {
                true => Extent::Rest,
                false => Extent::Part,
            };
            self.reading.send(granule, extent)?;
        }
        Ok(())
    }

    fn close(&mut self, outcome: Result<(), Fault>) {
        match (self.stage, outcome) {
            (Stage::Closed, _) => {}
            (Stage::Open, Ok(())) => self.reading.finish(),
            (Stage::Open, Err(fault)) => self.reading.fail(&fault),
        }
        self.stage = Stage::Closed;
    }
}

impl<R: GranuleReading> Drop for Import<R> {
    fn drop(&mut self) {
        self.close(Err(Fault::CANCELLED));
    }
}
