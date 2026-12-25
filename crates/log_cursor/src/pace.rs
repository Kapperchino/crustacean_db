use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_runtime::{event::Event, fault::Fault, host::Operation, priority::Priority};

use crate::{
    faults::BROKEN_PROMISE,
    launched::Launched,
    message::Page,
    network::{Address, Identity, LogNetwork, Settings, SmallReplies},
    reader::Reply,
};

#[derive(Clone, Copy, Default)]
struct Counts {
    slow: i32,
    fast: i32,
    unknown: i32,
}

#[derive(Clone, Copy)]
enum Speed {
    Fast,
    Slow,
    Unknown,
}

struct Tally<N> {
    network: N,
    settings: Rc<Settings>,
    source: Cell<Identity>,
    last_reset: Cell<f64>,
    counts: Cell<Counts>,
}

pub struct Pace<N> {
    tally: Rc<Tally<N>>,
    inspection: RefCell<Launched<()>>,
}

impl<N: LogNetwork> Tally<N> {
    fn count(&self, speed: Speed) {
        let counts = self.counts.get();
        self.counts.set(match speed {
            Speed::Fast => Counts {
                fast: counts.fast + 1,
                ..counts
            },
            Speed::Slow => Counts {
                slow: counts.slow + 1,
                ..counts
            },
            Speed::Unknown => Counts {
                unknown: counts.unknown + 1,
                ..counts
            },
        });
    }

    async fn inspect(self: Rc<Self>, address: Rc<impl Address>) -> Result<(), Fault> {
        self.counts.set(Counts::default());
        self.network
            .pause(self.settings.stats_interval, Priority::DEFAULT_DELAY)
            .await?;
        self.report(Event::info(c"SlowPeekStats"), &*address);
        if self.is_too_slow() {
            self.report(Event::info(c"ConnectionResetSlowPeek"), &*address);
            address.reset_connection();
            self.last_reset.set(self.network.now());
        }
        Ok(())
    }

    fn is_too_slow(&self) -> bool {
        let Counts { slow, fast, .. } = self.counts.get();
        f64::from(slow) >= self.settings.slow_replies
            && f64::from(slow) / f64::from(slow + fast) >= self.settings.slow_ratio
    }

    fn report(&self, event: Event, address: &impl Address) {
        let counts = self.counts.get();
        self.network.report(
            event
                .by(self.source.get().into())
                .detail(c"PeerAddress", address.to_string())
                .detail(c"SlowReplies", i64::from(counts.slow))
                .detail(c"FastReplies", i64::from(counts.fast))
                .detail(c"UnknownReplies", i64::from(counts.unknown)),
        );
    }
}

impl<N: LogNetwork> Pace<N> {
    pub fn new(network: N, settings: Rc<Settings>, source: Identity) -> Rc<Self> {
        Rc::new(Self {
            tally: Rc::new(Tally {
                network,
                settings,
                source: Cell::new(source),
                last_reset: Cell::new(0.0),
                counts: Cell::default(),
            }),
            inspection: RefCell::new(Launched::settled(Ok(()))),
        })
    }

    pub fn source(&self) -> Identity {
        self.tally.source.get()
    }

    pub fn rename(&self, source: Identity) {
        self.tally.source.set(source);
    }

    pub fn clock(
        self: &Rc<Self>,
        address: impl Address,
        reply: Operation<Reply<N::Page>>,
    ) -> Launched<Reply<N::Page>> {
        let pace = self.clone();
        Launched::start(async move {
            let started = pace.tally.network.now();
            match reply.await {
                Err(Fault {
                    code: BROKEN_PROMISE,
                    ..
                }) => std::future::pending().await,
                Err(fault) => Err(fault),
                Ok(reply) => {
                    pace.record(started, &reply, address);
                    Ok(reply)
                }
            }
        })
    }

    fn record(&self, started: f64, reply: &Reply<N::Page>, address: impl Address) {
        let (tally, now) = (&self.tally, self.tally.network.now());
        if now - tally.last_reset.get() > tally.settings.reset_interval {
            let speed = self.speed(now - started, reply);
            if let Speed::Slow = speed {
                self.inspect(address);
            }
            tally.count(speed);
        }
    }

    fn speed(&self, latency: f64, reply: &Reply<N::Page>) -> Speed {
        let settings = &self.tally.settings;
        let is_full = reply.page.bytes().len() >= settings.full_reply_bytes;
        match (latency > settings.longest_latency, settings.small_replies) {
            (false, _) => Speed::Fast,
            (true, SmallReplies::Counted) => Speed::Slow,
            (true, SmallReplies::Ignored) if is_full => Speed::Slow,
            (true, SmallReplies::Ignored) => Speed::Unknown,
        }
    }

    fn inspect(&self, address: impl Address) {
        let finished = self.inspection.borrow().is_ready();
        if finished {
            let inspection = Launched::start(self.tally.clone().inspect(Rc::new(address)));
            let _finished = self.inspection.replace(inspection);
        }
    }
}
