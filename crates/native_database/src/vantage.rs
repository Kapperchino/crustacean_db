use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{selector::KeySelector, version::Version};
use crustacean_native_client::{
    chart::{END, Located, Side},
    fallback::{Finding, Reach},
    journey::{
        Course, Delivery, Departure, Ending, Journey, Opening, Recourse as Detour, Rest, Shard,
        Sought, Stage, Trip,
    },
    reading::{Reading, Recourse, Step, read},
    selector::{Pursuit, Resolution, Selector},
    survey::{Leg, Repair, Survey},
};
use crustacean_native_network::station::Native;
use crustacean_read_your_writes::{page::Rest as Remainder, selector::Extremes};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_wire::interface::{
    common::{ReadOptions, SpanContext},
    storage::{GetKeyRequest, GetValueReply, GetValueRequest},
};
use futures::{
    FutureExt,
    future::{pending, try_join},
};

use crate::{
    atlas::{Keepers, channel},
    chronicle::{Chronicle, Happening},
    circle::Council,
    database::NativeDatabase,
    harvest::{Harvest, Yield, remainder},
    locating::{Bearing, keepers_of_key, keepers_of_range},
    message::NO_COMMITS,
    mischief::Spot,
    proxies::Generation,
    tenant::Domain,
    trail::{self, Trail},
};

#[derive(Clone)]
pub struct Vantage {
    pub database: NativeDatabase,
    pub version: Version,
    pub options: Option<ReadOptions>,
    pub generation: Generation,
    pub domain: Domain,
    pub span: SpanContext,
    pub tags: Option<Bytes>,
    pub chronicle: Rc<Chronicle>,
}

struct Lookup {
    vantage: Vantage,
    key: Bytes,
    asked: Cell<f64>,
    trail: Cell<Trail>,
    keepers: RefCell<Option<Located<Keepers>>>,
    reply: RefCell<Option<Rc<GetValueReply>>>,
}

impl Lookup {
    fn record(&self, happening: Happening<'_>) {
        let Vantage {
            database,
            chronicle,
            ..
        } = &self.vantage;
        chronicle.record(database, self.asked.get(), happening);
    }
}

#[derive(Clone)]
struct ValueDesk(Rc<Lookup>);

impl Hosted for ValueDesk {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.vantage.database.host()
    }
}

impl Reading for ValueDesk {
    fn start(&self) -> Operation<()> {
        async { Ok(()) }.boxed_local()
    }

    fn open(&self) -> Result<Step, Fault> {
        Ok(Step::Locate)
    }

    fn locate(&self) -> Operation<()> {
        let lookup = self.0.clone();
        async move {
            let bearing = lookup.vantage.bearing(channel::VALUE);
            let side = Side::Containing;
            let database = &lookup.vantage.database;
            let located = keepers_of_key(database, &lookup.key, side, bearing).await?;
            lookup.keepers.replace(Some(located));
            Ok(())
        }
        .boxed_local()
    }

    fn prepare(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn stumble(&self) -> Option<Fault> {
        None
    }

    fn replaced(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let lookup = self.0.clone();
        lookup.asked.set(self.now());
        async move {
            let Vantage {
                database,
                version,
                options,
                domain,
                span,
                ..
            } = lookup.vantage.clone();
            let keepers = lookup.keepers.borrow().clone();
            let Located {
                place: Keepers(circle),
                ..
            } = keepers.ok_or(Fault::INTERNAL)?;
            let (key, tags) = (lookup.key.clone(), lookup.vantage.sampled_tags());
            let (host, trail) = lookup.vantage.depart();
            let trail = trail.branch(host, c"GetValueAttachID");
            trail.mark(host, trail::VALUE, "NativeAPI.getValue.Before");
            database.mischief().disturb_read(Spot::Value, host)?;
            lookup.trail.set(trail);
            let options = trail.applied(&options);
            let council = Council::new(circle, channel::VALUE, move |reply| GetValueRequest {
                key: key.clone(),
                version,
                tags: tags.clone(),
                reply,
                span: span.clone(),
                tenant: domain.info(),
                options: options.clone(),
                commit_versions: NO_COMMITS,
            });
            let answer = council.balanced(Some(database.model())).await?;
            trail.mark(host, trail::VALUE, "NativeAPI.getValue.After");
            lookup.record(Happening::Value {
                latency: database.host().now() - lookup.asked.get(),
                bytes: answer.value.as_ref().map_or(0, Bytes::len),
                key: &lookup.key,
            });
            lookup.reply.replace(Some(answer));
            Ok(())
        }
        .boxed_local()
    }

    fn count_answer(&self) {}

    fn accept(&self) -> Result<Step, Fault> {
        Ok(Step::Done)
    }

    fn fall_back(&self) -> Operation<()> {
        async { Ok(()) }.boxed_local()
    }

    fn mourn(&self, _: Fault) {
        let location = "NativeAPI.getValue.Error";
        self.0.trail.get().mark(self.host(), trail::VALUE, location);
    }

    fn recourse(&self, fault: Fault) -> Recourse {
        Recourse::from(fault.code)
    }

    fn log_failure(&self, fault: Fault) {
        self.0.record(Happening::ValueFailed {
            code: fault.code,
            key: &self.0.key,
        });
    }

    fn forget(&self) {
        self.0.vantage.forget(&self.0.key, Side::Containing);
    }

    fn abandon(&self) {}
}

enum Turn {
    Travel,
    Finish(Ending),
    FallBack,
}

impl Vantage {
    fn bearing(&self, channel: u32) -> Bearing {
        Bearing {
            channel,
            version: self.version,
            generation: self.generation,
            domain: self.domain.clone(),
            trail: self.trail(),
        }
    }

    fn trail(&self) -> Trail {
        Trail::from(&self.options)
    }

    fn depart(&self) -> (&Native, Trail) {
        let (host, trail) = (self.database.host(), self.trail());
        let location = "NativeAPI.getLatestCommitVersions";
        trail.mark(host, trail::TRANSACTION, location);
        (host, trail)
    }

    pub fn sampled_tags(&self) -> Option<Bytes> {
        let tags = self.tags.clone();
        tags.filter(|_| self.database.samples_reads())
    }

    fn forget(&self, key: &Bytes, side: Side) {
        let atlas = self.database.atlas();
        atlas.forget(&self.domain.key(key), side);
    }

    async fn rest(&self) -> Result<(), Fault> {
        let (host, rest) = (
            self.database.host(),
            self.database.tuning().wrong_shard_rest(),
        );
        host.pause(rest.seconds, rest.priority).await
    }

    pub async fn value(self, key: Bytes) -> Result<Option<Bytes>, Fault> {
        let rest = self.database.tuning().wrong_shard_rest();
        let desk = ValueDesk(Rc::new(Lookup {
            vantage: self,
            key,
            asked: Cell::default(),
            trail: Cell::default(),
            keepers: RefCell::default(),
            reply: RefCell::default(),
        }));
        read(desk.clone(), rest).await?;
        let reply = desk.0.reply.borrow();
        Ok(reply.as_ref().and_then(|reply| reply.value.clone()))
    }

    async fn ask_key(&self, selector: &Selector, trail: Trail) -> Result<Selector, Fault> {
        let bearing = self.bearing(channel::KEY);
        let (key, side) = (&selector.key, selector.side());
        let located = keepers_of_key(&self.database, key, side, bearing).await?;
        let Self {
            version,
            options,
            domain,
            span,
            ..
        } = self.clone();
        let (wanted, tags) = (KeySelector::from(selector.clone()), self.sampled_tags());
        let ((host, _), options) = (self.depart(), trail.applied(&options));
        trail.mark(host, trail::KEY, "NativeAPI.getKey.Before");
        let Keepers(circle) = located.place;
        let council = Council::new(circle, channel::KEY, move |reply| GetKeyRequest {
            selector: wanted.clone(),
            version,
            tags: tags.clone(),
            reply,
            span: span.clone(),
            tenant: domain.info(),
            options: options.clone(),
            commit_versions: NO_COMMITS,
        });
        let reply = council.balanced(Some(self.database.model())).await?;
        trail.mark(host, trail::KEY, "NativeAPI.getKey.After");
        Ok(reply.selector.clone().into())
    }

    pub async fn key(&self, selector: Selector) -> Result<Bytes, Fault> {
        let host = self.database.host();
        let trail = self.trail().branch(host, c"GetKeyAttachID");
        trail.mark(host, trail::KEY, "NativeAPI.getKey.AfterVersion");
        let mut pursuit = selector.pursuit();
        while let Pursuit::Ask(selector) = pursuit {
            pursuit = match self.ask_key(&selector, trail).await {
                Ok(reached) => reached.pursuit_after_reply(),
                Err(fault) => {
                    trail.mark(host, trail::KEY, "NativeAPI.getKey.Error");
                    match Recourse::from(fault.code) {
                        Recourse::Retry => {
                            self.forget(&selector.key, selector.side());
                            self.rest().await?;
                            Pursuit::Ask(selector)
                        }
                        Recourse::Fail | Recourse::FallBack => Err(fault)?,
                    }
                }
            };
        }
        match pursuit {
            Pursuit::Found(key) => Ok(key),
            Pursuit::Ask(_) => Err(Fault::INTERNAL),
        }
    }

    async fn resolve(&self, selector: Selector) -> Result<Bytes, Fault> {
        match selector.resolution() {
            Resolution::Known(key) => Ok(key),
            Resolution::Sought => self.key(selector).await,
        }
    }

    async fn exactly<H: Harvest>(
        &self,
        harvest: &H,
        keys: Shard,
        trip: &Trip,
    ) -> Result<Yield<H::Sheaf>, Fault> {
        let mut survey = Survey::new(keys, trip.limits, trip.direction);
        let mut found = Yield::starting(Opening::Inside);
        let mut keepers: Vec<Keepers> = Vec::new();
        let mut leg = Leg::Locate;
        while !matches!(leg, Leg::Finish(_)) {
            leg = match leg {
                Leg::Locate => {
                    let Shard { begin, end } = survey.keys().clone();
                    let located = keepers_of_range(
                        &self.database,
                        &begin,
                        &end,
                        trip.direction,
                        self.database.tuning().shards_per_range,
                        self.bearing(channel::RANGE),
                    );
                    let located = located.await?;
                    let shards = located.iter().map(|located| Shard {
                        begin: located.begin.clone(),
                        end: located.end.clone(),
                    });
                    survey.enter(shards.collect());
                    keepers = located.into_iter().map(|located| located.place).collect();
                    Leg::Ask
                }
                _ => {
                    let place = keepers[survey.current()].clone();
                    let (host, trail) = self.depart();
                    trail.mark(host, trail::TRANSACTION, "NativeAPI.getExactRange.Before");
                    let asked =
                        harvest.gather(self, place, survey.ask(self.database.tuning().reply_bytes));
                    match asked.await {
                        Ok(load) => {
                            trail.mark(host, trail::TRANSACTION, "NativeAPI.getExactRange.After");
                            let leg = survey.digest(&load.summary())?;
                            found.sheaves.extend(load.sheaves);
                            leg
                        }
                        Err(fault) => match survey.repair(fault.code) {
                            Repair::Fail => Err(fault)?,
                            Repair::Refresh => {
                                let Shard { begin, end } = survey.keys();
                                let [begin, end] = [begin, end].map(|key| self.domain.key(key));
                                self.database.atlas().forget_between(&begin, &end);
                                self.rest().await?;
                                Leg::Locate
                            }
                        },
                    }
                }
            };
        }
        if let Leg::Finish(rest) = leg {
            found.rest = remainder(rest);
        }
        Ok(found)
    }

    async fn fall_back<H: Harvest>(
        &self,
        harvest: &H,
        trip: &Trip,
    ) -> Result<Yield<H::Sheaf>, Fault> {
        let ends = try_join(
            self.resolve(trip.begin.clone()),
            self.resolve(trip.end.clone()),
        );
        let (begin, end) = ends.await?;
        let keys = Shard {
            begin: begin.clone(),
            end: end.clone(),
        };
        let found = match begin < end {
            true => self.exactly(harvest, keys, trip).await?,
            false => Yield::starting(Opening::Inside),
        };
        let finding = Finding {
            direction: trip.direction,
            more: found.rest == Remainder::More,
            from_first_key: begin.is_empty() && begin < end,
            to_last_key: end == END && begin < end,
        };
        let Reach { from_start, to_end } = finding.reach();
        Ok(Yield {
            extremes: Extremes {
                begin: from_start,
                end: to_end,
            },
            ..found
        })
    }

    async fn travel<H: Harvest>(
        &self,
        harvest: &H,
        journey: &mut Journey,
        found: &mut Yield<H::Sheaf>,
        sought: Sought,
    ) -> Result<Turn, Fault> {
        let bearing = self.bearing(channel::RANGE);
        let located = keepers_of_key(&self.database, &sought.key, sought.side, bearing).await?;
        let shard = Shard {
            begin: located.begin,
            end: located.end,
        };
        let ask = journey.ask(shard, self.database.tuning().reply_bytes);
        let (host, trail) = self.depart();
        let trail = trail.branch(host, c"TransactionAttachID");
        trail.mark(host, trail::TRANSACTION, "NativeAPI.getRange.Before");
        let asked = match self.database.mischief().disturb_read(Spot::Range, host) {
            Ok(()) => harvest.gather(self, located.place, ask).await,
            Err(fault) => Err(fault),
        };
        let location = match &asked {
            Ok(_) => "NativeAPI.getRange.After",
            Err(_) => "NativeAPI.getRange.Error",
        };
        trail.mark(host, trail::TRANSACTION, location);
        let stage = match asked {
            Ok(load) => {
                let stage = journey.digest(&load.summary())?;
                found.sheaves.extend(load.sheaves);
                stage
            }
            Err(fault) => match journey.recourse(fault.code) {
                Detour::Fail => Err(fault)?,
                Detour::FallBack(sought) => {
                    self.forget(&sought.key, sought.side);
                    Stage::FallBack
                }
                Detour::Retry(sought) => {
                    self.forget(&sought.key, sought.side);
                    self.rest().await?;
                    Stage::Continue
                }
            },
        };
        Ok(match stage {
            Stage::Continue => Turn::Travel,
            Stage::FallBack => Turn::FallBack,
            Stage::Finish(ending) => Turn::Finish(ending),
        })
    }

    pub async fn range<H: Harvest>(self, harvest: H, trip: Trip) -> Result<Yield<H::Sheaf>, Fault> {
        let (database, chronicle) = (self.database.clone(), self.chronicle.clone());
        let (begin, end) = (trip.begin.key.clone(), trip.end.key.clone());
        let began = database.host().now();
        let outcome = self.travelled(harvest, trip).await;
        let happening = match &outcome {
            Ok(found) => Happening::Range {
                latency: database.host().now() - began,
                bytes: found.bytes(),
                begin: &begin,
                end: &end,
            },
            Err(fault) => Happening::RangeFailed {
                code: fault.code,
                begin: &begin,
                end: &end,
            },
        };
        chronicle.record(&database, began, happening);
        outcome
    }

    async fn travelled<H: Harvest>(self, harvest: H, trip: Trip) -> Result<Yield<H::Sheaf>, Fault> {
        let Departure {
            mut journey,
            opening,
        } = Journey::depart(trip.clone())?;
        let mut found = Yield::starting(opening);
        let mut turn = Turn::Travel;
        while let Turn::Travel = turn {
            turn = match journey.course() {
                Course::Arrived => Turn::Finish(Ending {
                    delivery: Delivery::InParts,
                    rest: Rest::Nothing,
                    through: None,
                }),
                Course::Locate(sought) => {
                    self.travel(&harvest, &mut journey, &mut found, sought)
                        .await?
                }
            };
        }
        match turn {
            Turn::Finish(ending) => Ok(found.finish(ending)),
            Turn::FallBack | Turn::Travel => self.fall_back(&harvest, &trip).await,
        }
    }
}
