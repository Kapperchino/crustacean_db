use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{address::Address, version::Version};
use crustacean_log_system::delivery::{
    Connection, Push, Speed, Tally, Tolerance, measure, sample_connection,
};
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use futures::FutureExt;

use crate::{histograms::Histogram, voice::Voice};

const TOLERANCE: Tolerance = Tolerance {
    longest_latency: 0.5,
    pause_between_resets: 300.0,
    sampling: 10.0,
    slow_replies: 2.0,
    slow_ratio: 0.5,
};

pub struct Line {
    voice: Voice,
    network: NativeNetwork,
    address: Address,
    histogram: Rc<Histogram>,
    reset_at: Cell<f64>,
    tally: Cell<Tally>,
    sampling: RefCell<Eventual<()>>,
}

impl Line {
    pub fn to(
        voice: &Voice,
        network: &NativeNetwork,
        address: Address,
        histogram: Rc<Histogram>,
    ) -> Rc<Self> {
        Rc::new(Self {
            reset_at: Cell::new(voice.now()),
            voice: voice.clone(),
            network: network.clone(),
            address,
            histogram,
            tally: Cell::default(),
            sampling: RefCell::new(Eventual::ready(())),
        })
    }
}

pub struct Shipment {
    pub line: Rc<Line>,
    pub acknowledged: Eventual<Version>,
}

impl Shipment {
    pub async fn arrive(self) -> Result<Version, Fault> {
        measure(self, TOLERANCE).await
    }
}

impl Connection for Shipment {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.line.voice
    }

    fn last_reset(&self) -> f64 {
        self.line.reset_at.get()
    }

    fn begin_sampling_when_idle(&self) {
        let is_idle = self.line.sampling.borrow().is_settled();
        if is_idle {
            let watched = Self {
                line: self.line.clone(),
                acknowledged: Eventual::ready(Version(0)),
            };
            let sampling = Eventual::launch(sample_connection(watched, TOLERANCE));
            self.line.sampling.replace(sampling);
        }
    }

    fn count(&self, speed: Speed) {
        let Tally { slow, fast } = self.line.tally.get();
        self.line.tally.set(match speed {
            Speed::Fast => Tally {
                slow,
                fast: fast + 1,
            },
            Speed::Slow => Tally {
                slow: slow + 1,
                fast,
            },
        });
    }

    fn clear(&self) {
        self.line.tally.take();
    }

    fn tally(&self) -> Tally {
        self.line.tally.get()
    }

    fn peer(&self) -> String {
        self.line.address.to_string()
    }

    fn reset(&self) {
        self.line.network.reset(self.line.address);
        self.line.reset_at.set(self.line.voice.now());
    }
}

impl Push for Shipment {
    fn acknowledgement(&self) -> Operation<Version> {
        self.acknowledged.clone().into_future().boxed_local()
    }

    fn sample(&self, seconds: f64) {
        self.line.histogram.sample_seconds(seconds);
    }
}
