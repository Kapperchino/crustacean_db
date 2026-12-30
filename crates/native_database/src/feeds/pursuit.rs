use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_client::{
    chart::{Direction, Located},
    feed::{follow::Follow, relay::relay, route::Headway},
    streaming::Condition,
};
use crustacean_native_network::{service::Interface, station::Native, streaming::Streaming};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::Promise,
};
use crustacean_transport::station::Availability;
use crustacean_wire::{
    domain::Flag,
    interface::feeds::{ChangeFeedStreamReply, ChangeFeedStreamRequest},
    reply::ReplyPromise,
    uid::Uid,
};
use futures::FutureExt;

use crate::{
    atlas::{Keepers, channel::FEED_STREAM},
    database::NativeDatabase,
    feeds::{
        Subject,
        course::{Course, Source},
        gathering::gathered,
        registry::range_of,
        relay::Courier,
        server::Server,
    },
    locating::{Bearing, keepers_of_range},
    message::{LATEST, NO_SPAN},
    options::USUAL_READ,
    proxies::Generation,
    tenant::Domain,
    trail::Trail,
};

const UNLOCATED: Fault = Fault::genuine(ErrorCode::UNKNOWN_CHANGE_FEED);

struct Place {
    located: Located<Keepers>,
    chosen: usize,
}

pub struct Pursuit {
    database: NativeDatabase,
    pub course: Rc<Course>,
    subject: Subject,
    pub begin: Cell<Version>,
    keys: RefCell<KeyRange>,
    places: RefCell<Vec<Place>>,
}

#[derive(Clone)]
pub struct Pursuer(pub Rc<Pursuit>);

pub struct Round {
    pub replaced: Promise<()>,
    pub sources: Vec<Source>,
    pub servers: Vec<Rc<Server>>,
}

fn overlap(range: &KeyRange, other: &KeyRange) -> KeyRange {
    range.since(other.begin()).until(other.end())
}

impl Pursuer {
    pub fn new(database: &NativeDatabase, course: &Rc<Course>, subject: Subject) -> Self {
        Self(Rc::new(Pursuit {
            database: database.clone(),
            course: course.clone(),
            begin: Cell::new(subject.begin),
            keys: RefCell::new(subject.range.clone()),
            places: RefCell::default(),
            subject,
        }))
    }

    fn chosen(&self) -> Vec<(Rc<Interface>, KeyRange)> {
        let places = self.0.places.borrow();
        let whole = &self.0.subject.range;
        let is_alone = places.len() == 1;
        let chosen = places.iter().map(|Place { located, chosen }| {
            let interface = located.place.0.members()[*chosen].interface.clone();
            let part = whole.since(&located.begin).until(&located.end);
            let range = match is_alone {
                true => whole.clone(),
                false => part,
            };
            (interface, range)
        });
        chosen.collect()
    }

    fn source(&self, interface: &Rc<Interface>, range: KeyRange, sources: usize) -> Source {
        let Subject {
            id, end, buffer, ..
        } = &self.0.subject;
        let request = |reply: ReplyPromise<ChangeFeedStreamReply>| ChangeFeedStreamRequest {
            feed: id.clone(),
            begin: self.0.begin.get(),
            end: *end,
            range,
            reply,
            span: NO_SPAN,
            reply_buffer_size: match sources {
                1 => buffer.bytes,
                several => buffer.share(several),
            },
            can_read_popped: self.0.subject.popped_data,
            id: Uid::random(),
            options: Some(USUAL_READ),
            encrypted: Flag::Off,
        };
        Rc::new(Streaming::open(interface, FEED_STREAM, request))
    }

    fn open_round(&self) -> Round {
        let chosen = self.chosen();
        let sources: Vec<Source> = chosen
            .iter()
            .map(|(interface, range)| self.source(interface, range.clone(), chosen.len()))
            .collect();
        let feeds = self.0.database.feeds();
        let servers = chosen.iter().map(|(interface, _)| feeds.server(interface));
        let servers: Vec<Rc<Server>> = servers.collect();
        let course = &self.0.course;
        Round {
            replaced: course.begin_round(sources.clone(), servers.clone()),
            sources,
            servers,
        }
    }
}

impl Hosted for Pursuer {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.database.host()
    }
}

impl Follow for Pursuer {
    fn begin(&self) -> Version {
        self.0.begin.get()
    }

    fn start_over(&self) {
        self.0.places.take();
    }

    fn find_range(&self) -> Operation<()> {
        let pursuit = self.0.clone();
        async move {
            let Subject { id, range, .. } = &pursuit.subject;
            let whole = range_of(&pursuit.database, id, pursuit.begin.get()).await?;
            pursuit.keys.replace(overlap(&whole, range));
            Ok(())
        }
        .boxed_local()
    }

    fn locate(&self) -> Operation<()> {
        let pursuit = self.0.clone();
        let bearing = Bearing {
            channel: FEED_STREAM,
            version: LATEST,
            generation: Generation::Regular,
            domain: Domain::default(),
            trail: Trail::default(),
        };
        async move {
            let keys = pursuit.keys.borrow().clone();
            let located = keepers_of_range(
                &pursuit.database,
                keys.begin(),
                keys.end(),
                Direction::Forward,
                pursuit.database.tuning().feeds.most_places,
                bearing,
            );
            let located = located.await?.into_iter();
            let places = located.map(|located| Place { located, chosen: 0 });
            pursuit.places.replace(places.collect());
            Ok(())
        }
        .boxed_local()
    }

    fn settle_places(&self) -> Result<usize, Fault> {
        let places = self.0.places.borrow().len();
        (places < self.0.database.tuning().feeds.most_places as usize)
            .then_some(places)
            .ok_or(UNLOCATED)
    }

    fn replicas(&self, place: usize) -> Vec<Condition> {
        let places = self.0.places.borrow();
        let circle = &places[place].located.place.0;
        let members = 0..circle.members().len();
        let conditions = members.map(|member| match circle.availability(member, FEED_STREAM) {
            Availability::Available => Condition::Healthy,
            Availability::Failed => Condition::Failed,
        });
        conditions.collect()
    }

    fn choose(&self, place: usize, replica: usize) {
        self.0.places.borrow_mut()[place].chosen = replica;
    }

    fn stumble(&self) -> Option<Operation<()>> {
        None
    }

    fn await_replica(&self, place: usize) -> Operation<()> {
        let circle = self.0.places.borrow()[place].located.place.0.clone();
        async move { circle.endure_outage(FEED_STREAM).await }.boxed_local()
    }

    fn read(&self) -> Operation<()> {
        let (pursuer, round) = (self.clone(), self.open_round());
        match round.sources.len() {
            1 => relay(Courier::new(&pursuer, &round)).boxed_local(),
            _ => gathered(pursuer, round).boxed_local(),
        }
    }

    fn let_go(&self) {
        self.0.course.let_go();
    }

    fn count_fatal(&self) {}

    fn end_mutations(&self, fault: Fault) {
        self.0.course.batches.end(fault);
    }

    fn end_progress(&self, fault: Fault) {
        self.0.course.end_progress(fault);
    }

    fn fall_behind(&self) {
        if self.0.course.behind.get() == 0 {
            self.0.course.behind.set(1);
        }
    }

    fn forget(&self) {
        let (database, keys) = (&self.0.database, self.0.keys.borrow());
        database.feeds().forget(&self.0.subject.id);
        database.atlas().forget_between(keys.begin(), keys.end());
    }

    fn lament_retry(&self, fault: Fault, headway: Headway) {
        let error = Event::info(c"ChangeFeedClientError").unnamed();
        let error = error
            .detail(c"ErrorCode", i64::from(fault.code.0))
            .detail(c"BeginVersion", self.0.begin.get().0)
            .detail(c"AnyProgress", i64::from(headway == Headway::Moving));
        self.report(error);
    }

    fn lament_end(&self, fault: Fault) {
        let error = Event::info(c"ChangeFeedClientErrorNonRetryable").unnamed();
        self.report(error.detail(c"ErrorCode", i64::from(fault.code.0)));
    }
}
