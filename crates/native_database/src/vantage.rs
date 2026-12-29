use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_core::{
    protocol::{Continuation, Row},
    selector::KeySelector,
    version::Version,
};
use crustacean_native_client::{
    chart::{END, Located, Side},
    fallback::{Finding, Reach},
    journey::{
        Ask, Course, Delivery, Departure, Ending, Journey, Opening, Recourse as Detour, Reply,
        Rest, Shard, Sought, Stage, Trip,
    },
    limits::{Amount, Quota},
    reading::{Reading, Recourse, Step, read},
    selector::{Pursuit, Resolution, Selector},
    survey::{Leg, Repair, Survey},
};
use crustacean_native_network::station::Native;
use crustacean_read_your_writes::{
    page::{Page, Rest as Remainder},
    selector::Extremes,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_wire::interface::{
    common::ReadOptions,
    storage::{
        GetKeyRequest, GetKeyValuesReply, GetKeyValuesRequest, GetValueReply, GetValueRequest,
    },
};
use futures::{
    FutureExt,
    future::{pending, try_join},
};

use crate::{
    atlas::{Keepers, channel},
    circle::Council,
    database::NativeDatabase,
    knobs::{REPLY_BYTES, SHARDS_PER_RANGE, WRONG_SHARD_REST},
    locating::{Bearing, keepers_of_key, keepers_of_range},
    message::{NO_COMMITS, NO_SPAN, NOBODY},
    proxies::Generation,
};

const ROW_OVERHEAD: usize = 8;

#[derive(Clone)]
pub struct Vantage {
    pub database: NativeDatabase,
    pub version: Version,
    pub options: Option<ReadOptions>,
    pub generation: Generation,
}

struct Lookup {
    vantage: Vantage,
    key: Bytes,
    keepers: RefCell<Option<Located<Keepers>>>,
    reply: RefCell<Option<Rc<GetValueReply>>>,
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
        async move {
            let Vantage {
                database,
                version,
                options,
                ..
            } = lookup.vantage.clone();
            let keepers = lookup.keepers.borrow().clone();
            let Located {
                place: Keepers(circle),
                ..
            } = keepers.ok_or(Fault::INTERNAL)?;
            let key = lookup.key.clone();
            let council = Council::new(circle, channel::VALUE, move |reply| GetValueRequest {
                key: key.clone(),
                version,
                tags: None,
                reply,
                span: NO_SPAN,
                tenant: NOBODY,
                options: options.clone(),
                commit_versions: NO_COMMITS,
            });
            let answer = council.balanced(Some(database.model())).await?;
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

    fn mourn(&self, _: Fault) {}

    fn recourse(&self, fault: Fault) -> Recourse {
        Recourse::from(fault.code)
    }

    fn log_failure(&self, _: Fault) {}

    fn forget(&self) {
        let atlas = self.0.vantage.database.atlas();
        atlas.forget(&self.0.key, Side::Containing);
    }

    fn abandon(&self) {}
}

#[derive(Clone, Debug)]
pub struct Found {
    rows: Vec<Row>,
    rest: Remainder,
    extremes: Extremes,
    through: Option<Bytes>,
}

impl From<Found> for Page {
    fn from(found: Found) -> Self {
        Self {
            rows: found.rows.into(),
            rest: found.rest,
            extremes: found.extremes,
            through: found.through,
        }
    }
}

impl Found {
    fn starting(opening: Opening) -> Self {
        Self {
            rows: Vec::new(),
            rest: Remainder::Nothing,
            extremes: Extremes {
                begin: opening == Opening::Start,
                end: false,
            },
            through: None,
        }
    }

    fn finish(self, ending: Ending) -> Self {
        Self {
            rest: remainder(ending.rest),
            through: ending.through,
            ..self
        }
    }
}

fn remainder(rest: Rest) -> Remainder {
    match rest {
        Rest::More => Remainder::More,
        Rest::Nothing => Remainder::Nothing,
    }
}

fn summary(reply: &GetKeyValuesReply) -> Reply {
    let rows = &reply.rows.0;
    let bytes: usize = rows.iter().map(|row| ROW_OVERHEAD + row.payload()).sum();
    let key = |row: Option<&Row>| row.map(|row| row.key.clone()).unwrap_or_default();
    Reply {
        amount: Amount {
            rows: rows.len() as i32,
            bytes: bytes as i32,
        },
        first: key(rows.first()),
        last: key(rows.last()),
        more: reply.more == Continuation::More,
    }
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
        }
    }

    async fn rest(&self) -> Result<(), Fault> {
        let host = self.database.host();
        host.pause(WRONG_SHARD_REST.seconds, WRONG_SHARD_REST.priority)
            .await
    }

    pub async fn value(self, key: Bytes) -> Result<Option<Bytes>, Fault> {
        let desk = ValueDesk(Rc::new(Lookup {
            vantage: self,
            key,
            keepers: RefCell::default(),
            reply: RefCell::default(),
        }));
        read(desk.clone(), WRONG_SHARD_REST).await?;
        let reply = desk.0.reply.borrow();
        Ok(reply.as_ref().and_then(|reply| reply.value.clone()))
    }

    async fn ask_key(&self, selector: &Selector) -> Result<Selector, Fault> {
        let bearing = self.bearing(channel::KEY);
        let (key, side) = (&selector.key, selector.side());
        let located = keepers_of_key(&self.database, key, side, bearing).await?;
        let (version, options) = (self.version, self.options.clone());
        let wanted = KeySelector::from(selector.clone());
        let Keepers(circle) = located.place;
        let council = Council::new(circle, channel::KEY, move |reply| GetKeyRequest {
            selector: wanted.clone(),
            version,
            tags: None,
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: options.clone(),
            commit_versions: NO_COMMITS,
        });
        let reply = council.balanced(Some(self.database.model())).await?;
        Ok(reply.selector.clone().into())
    }

    pub async fn key(&self, selector: Selector) -> Result<Bytes, Fault> {
        let mut pursuit = selector.pursuit();
        while let Pursuit::Ask(selector) = pursuit {
            pursuit = match self.ask_key(&selector).await {
                Ok(reached) => reached.pursuit_after_reply(),
                Err(fault) => match Recourse::from(fault.code) {
                    Recourse::Retry => {
                        let atlas = self.database.atlas();
                        atlas.forget(&selector.key, selector.side());
                        self.rest().await?;
                        Pursuit::Ask(selector)
                    }
                    Recourse::Fail | Recourse::FallBack => Err(fault)?,
                },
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

    async fn ask_rows(
        &self,
        Keepers(circle): Keepers,
        ask: Ask,
    ) -> Result<Rc<GetKeyValuesReply>, Fault> {
        let (version, options) = (self.version, self.options.clone());
        let [begin, end] = [ask.begin, ask.end].map(KeySelector::from);
        let Quota { rows, bytes } = ask.quota;
        let council = Council::new(circle, channel::RANGE, move |reply| GetKeyValuesRequest {
            begin: begin.clone(),
            end: end.clone(),
            version,
            limit: rows,
            byte_limit: bytes,
            tags: None,
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: options.clone(),
            commit_versions: NO_COMMITS,
        });
        council.balanced(Some(self.database.model())).await
    }

    async fn exactly(&self, keys: Shard, trip: &Trip) -> Result<Found, Fault> {
        let mut survey = Survey::new(keys, trip.limits, trip.direction);
        let mut found = Found::starting(Opening::Inside);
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
                        SHARDS_PER_RANGE,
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
                    let asked = self.ask_rows(place, survey.ask(REPLY_BYTES));
                    match asked.await {
                        Ok(reply) => {
                            found.rows.extend(reply.rows.0.iter().cloned());
                            survey.digest(&summary(&reply))?
                        }
                        Err(fault) => match survey.repair(fault.code) {
                            Repair::Fail => Err(fault)?,
                            Repair::Refresh => {
                                let Shard { begin, end } = survey.keys();
                                self.database.atlas().forget_between(begin, end);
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

    async fn fall_back(&self, trip: &Trip) -> Result<Found, Fault> {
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
            true => self.exactly(keys, trip).await?,
            false => Found::starting(Opening::Inside),
        };
        let finding = Finding {
            direction: trip.direction,
            more: found.rest == Remainder::More,
            from_first_key: begin.is_empty() && begin < end,
            to_last_key: end == END && begin < end,
        };
        let Reach { from_start, to_end } = finding.reach();
        Ok(Found {
            extremes: Extremes {
                begin: from_start,
                end: to_end,
            },
            ..found
        })
    }

    async fn travel(
        &self,
        journey: &mut Journey,
        found: &mut Found,
        sought: Sought,
    ) -> Result<Turn, Fault> {
        let bearing = self.bearing(channel::RANGE);
        let located = keepers_of_key(&self.database, &sought.key, sought.side, bearing).await?;
        let shard = Shard {
            begin: located.begin,
            end: located.end,
        };
        let asked = self
            .ask_rows(located.place, journey.ask(shard, REPLY_BYTES))
            .await;
        let stage = match asked {
            Ok(reply) => {
                found.rows.extend(reply.rows.0.iter().cloned());
                journey.digest(&summary(&reply))?
            }
            Err(fault) => match journey.recourse(fault.code) {
                Detour::Fail => Err(fault)?,
                Detour::FallBack(sought) => {
                    self.database.atlas().forget(&sought.key, sought.side);
                    Stage::FallBack
                }
                Detour::Retry(sought) => {
                    self.database.atlas().forget(&sought.key, sought.side);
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

    pub async fn range(self, trip: Trip) -> Result<Found, Fault> {
        let Departure {
            mut journey,
            opening,
        } = Journey::depart(trip.clone())?;
        let mut found = Found::starting(opening);
        let mut turn = Turn::Travel;
        while let Turn::Travel = turn {
            turn = match journey.course() {
                Course::Arrived => Turn::Finish(Ending {
                    delivery: Delivery::InParts,
                    rest: Rest::Nothing,
                    through: None,
                }),
                Course::Locate(sought) => self.travel(&mut journey, &mut found, sought).await?,
            };
        }
        match turn {
            Turn::Finish(ending) => Ok(found.finish(ending)),
            Turn::FallBack | Turn::Travel => self.fall_back(&trip).await,
        }
    }
}
