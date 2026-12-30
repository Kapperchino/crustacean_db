use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::{crew::Crew, event::Event, fault::Fault, host::Host};
use crustacean_storage_server::visit::Bill;
use crustacean_wire::interface::database_info::ReadLatencyBands;
use futures::future::select;

use crate::{household::Household, samples::LatencyBands, voice::Voice};

struct Limits {
    bytes: i64,
    offset: u32,
}

struct Measure {
    bands: Rc<LatencyBands>,
    limits: Limits,
}

#[derive(Default)]
pub struct Banding(RefCell<Option<Measure>>);

impl Banding {
    pub fn add(&self, now: f64, seconds: f64, bill: Bill) {
        if let Some(Measure { bands, limits }) = &*self.0.borrow() {
            match bill.bytes > limits.bytes || bill.farthest_offset > limits.offset {
                true => bands.leave_out(now),
                false => bands.add(now, seconds),
            }
        }
    }

    fn measure(&self, voice: &Voice, wanted: Option<&ReadLatencyBands>) -> Crew {
        let updating = Event::info(c"LatencyBandReadUpdatingConfig")
            .unnamed()
            .detail(c"Present", i64::from(wanted.is_some()));
        voice.report(updating);
        let crew = Crew::default();
        let measure = wanted.map(|wanted| Measure {
            bands: LatencyBands::new(
                c"ReadLatencyBands",
                voice.id,
                &wanted.latencies.bands,
                voice.now(),
            ),
            limits: Limits {
                bytes: wanted.max_read_bytes.unwrap_or(i32::MAX).into(),
                offset: wanted
                    .max_key_selector_offset
                    .unwrap_or(i32::MAX)
                    .unsigned_abs(),
            },
        });
        measure
            .iter()
            .filter(|_| wanted.is_some_and(|wanted| !wanted.latencies.bands.is_empty()))
            .for_each(|measure| crew.add(measure.bands.clone().log(voice.host.clone())));
        self.0.replace(measure);
        crew
    }

    pub async fn follow(
        self: Rc<Self>,
        household: Rc<Household>,
        voice: Voice,
    ) -> Result<(), Fault> {
        let mut known = None;
        let mut logging = Crew::default();
        loop {
            let news = household.news.get();
            let wanted = news.and_then(|news| Some(news.0.latency_bands.as_ref()?.reads.clone()));
            if wanted != known {
                logging = self.measure(&voice, wanted.as_ref());
                known = wanted;
            }
            let failure = logging.failure();
            let change = household.news.next_change();
            select(change, failure).await.factor_first().0?;
        }
    }
}
