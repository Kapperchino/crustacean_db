use std::{
    cell::{Cell, RefCell},
    rc::{Rc, Weak},
};

use crustacean_runtime::{
    event::Event, eventual::Eventual, fault::Fault, host::Host, priority::Priority,
};

use crate::{
    binding::{Binding, Reach, Shape},
    envelope,
    ids::{PageId, QueueId},
    leaf::{Leaf, Position},
    page::Page,
    reader::{RECORDS_FILL_THEIR_PAGE, Reader, Spent, Step},
    record::{Chore, Codec, Stamina},
    space::Space,
    writer::{Room, Tail, Writer},
};

const PEEKS_BETWEEN_YIELDS: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Counts {
    pub pages: i64,
    pub records: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueState {
    pub id: QueueId,
    pub shape: Shape,
    pub head: Position,
    pub tail: PageId,
    pub counts: Counts,
    pub reach: Reach,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Front,
    Back,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Work {
    Pending,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    Pop,
    Peek,
}

struct Batch<R> {
    records: Vec<R>,
    next: Position,
}

pub struct Queue<S: Space, C: Codec> {
    space: Weak<S>,
    codec: C,
    binding: Binding,
    head: Rc<Reader<S::Page>>,
    front: Writer<S::Page>,
    back: Writer<S::Page>,
    fresh_tail: RefCell<Option<Eventual<PageId>>>,
    reach: Cell<Reach>,
    counts: Cell<Counts>,
}

impl<S: Space, C: Codec> Queue<S, C> {
    pub fn create(space: &Rc<S>, codec: C, id: QueueId, shape: Shape, first: PageId) -> Rc<Self> {
        let state = QueueState {
            id,
            shape,
            head: Position {
                page: first,
                offset: 0,
            },
            tail: first,
            counts: Counts {
                pages: 1,
                records: 0,
            },
            reach: Reach::UNKNOWN,
        };
        let queue = Self::assemble(space, codec, &state);
        queue.back.open(space, &queue.binding, first, Reach::Fresh);
        queue
    }

    pub fn recover(space: &Rc<S>, codec: C, state: &QueueState) -> Rc<Self> {
        let queue = Self::assemble(space, codec, state);
        match state.shape {
            Shape::Scattered => queue.head.start(space),
            Shape::Extents => queue.approach_extent(space),
        }
        queue
            .back
            .open(space, &queue.binding, state.tail, state.reach);
        queue
    }

    fn assemble(space: &Rc<S>, codec: C, state: &QueueState) -> Rc<Self> {
        Rc::new(Self {
            space: Rc::downgrade(space),
            codec,
            binding: Binding {
                queue: state.id,
                shape: state.shape,
                extent_pages: space.pages_per_extent(),
            },
            head: Rc::new(Reader::new(state.head, state.tail)),
            front: Writer::default(),
            back: Writer::default(),
            fresh_tail: RefCell::default(),
            reach: Cell::new(state.reach),
            counts: Cell::new(state.counts),
        })
    }

    pub fn id(&self) -> QueueId {
        self.binding.queue
    }

    pub fn counts(&self) -> Counts {
        self.counts.get()
    }

    pub fn state(&self) -> QueueState {
        QueueState {
            id: self.binding.queue,
            shape: self.binding.shape,
            head: self.head.position(),
            tail: self.back.page_id(),
            counts: self.counts.get(),
            reach: self.reach.get(),
        }
    }

    pub fn cancel(&self) {
        self.head.cancel();
        self.back.cancel();
        self.front.cancel();
        let fresh_tail = self.fresh_tail.borrow().clone();
        fresh_tail
            .into_iter()
            .for_each(|fresh_tail| fresh_tail.cancel());
    }

    pub fn reset_head(&self) {
        self.head.restart(&self.space());
    }

    pub fn push(self: &Rc<Self>, end: End, record: C::Record) {
        let writing = Eventual::launch(self.clone().write(end, record));
        self.writer(end).follow(writing);
    }

    pub fn pop(self: &Rc<Self>, limit: Option<C::Record>) -> Eventual<Option<C::Record>> {
        self.read(self.head.clone(), limit, Purpose::Pop)
    }

    pub fn peek(self: &Rc<Self>) -> Eventual<Option<C::Record>> {
        self.read(self.peeker(), None, Purpose::Peek)
    }

    pub async fn peek_all(self: Rc<Self>) -> Result<Vec<C::Record>, Fault> {
        let reader = self.peeker();
        let mut records = Vec::new();
        while let Some(record) = self.read(reader.clone(), None, Purpose::Peek).await? {
            records.push(record);
            if records.len() % PEEKS_BETWEEN_YIELDS == 0 {
                self.give_way().await?;
            }
        }
        Ok(records)
    }

    pub async fn replay(
        self: Rc<Self>,
        mut receive: impl FnMut(Vec<C::Record>) + 'static,
    ) -> Result<(), Fault> {
        let space = self.space();
        let end = self.head.end();
        let mut position = self.head.position();
        let mut near = (position.page != end)
            .then(|| space.clone().load_extent(position.page))
            .and_then(|loading| loading.outcome().cloned().and_then(Result::ok));
        let mut total = 0;
        let mut progress = self.progress(position, end);
        while let Work::Pending = progress {
            let extent = match near.take() {
                Some(extent) => extent,
                None => {
                    let extent = space.clone().load_extent(position.page).await?;
                    self.give_way().await?;
                    extent
                }
            };
            let batch = self.read_extent(&space, &extent, position, end)?;
            drop(extent);
            position = batch.next;
            total += batch.records.len() as i64;
            progress = self.progress(position, end);
            receive(batch.records);
            if let Work::Pending = progress {
                space.leave_extent();
            }
        }
        let expected = self.counts.get().records;
        match total == 0 || total == expected {
            true => Ok(()),
            false => {
                let fault = Fault::violated("a queue holds as many records as it counts");
                space.host().report(
                    Event::error(c"RedwoodQueueNumEntriesMisMatch")
                        .because(fault)
                        .detail(c"EntriesRead", total)
                        .detail(c"ExpectedEntries", expected),
                );
                Err(fault)
            }
        }
    }

    pub async fn pre_flush(self: Rc<Self>) -> Result<Work, Fault> {
        self.quiet().await?;
        match self.is_busy() {
            true => Ok(Work::Pending),
            false => self.prepare_tail(),
        }
    }

    pub fn finish_flush(&self) -> Result<(), Fault> {
        match self.is_busy() {
            true => Err(Fault::violated("a queue is quiet when its flush finishes")),
            false => {
                self.replace_tail();
                Ok(())
            }
        }
    }

    fn replace_tail(&self) {
        let space = self.space();
        let fresh_tail = self.fresh_tail.borrow_mut().take();
        let fresh_tail = fresh_tail.and_then(|tail| tail.outcome().cloned());
        if let Some(Ok(page)) = fresh_tail {
            self.back.finish(&space, Position { page, offset: 0 });
            self.adjust(Counts {
                pages: 1,
                records: 0,
            });
        }
        if let Tail::Dirty = self.front.tail() {
            self.front.finish(&space, self.head.position());
            self.head.rewind(Position {
                page: self.front.first_written(),
                offset: 0,
            });
        }
        let tail = self.back.page_id();
        self.head.extend(tail);
        self.back.reset(tail);
        self.back
            .open(&space, &self.binding, tail, self.reach.get());
        self.front.reset(PageId::NONE);
    }

    pub async fn flush(self: Rc<Self>) -> Result<(), Fault> {
        while let Work::Pending = self.clone().pre_flush().await? {}
        self.finish_flush()
    }

    fn space(&self) -> Rc<S> {
        self.space.upgrade().expect("the pager outlives its queues")
    }

    fn writer(&self, end: End) -> &Writer<S::Page> {
        match end {
            End::Front => &self.front,
            End::Back => &self.back,
        }
    }

    fn adjust(&self, change: Counts) {
        let counts = self.counts.get();
        self.counts.set(Counts {
            pages: counts.pages + change.pages,
            records: counts.records + change.records,
        });
    }

    fn peeker(&self) -> Rc<Reader<S::Page>> {
        let reader = Reader::new(self.head.position(), self.head.end());
        reader.start(&self.space());
        Rc::new(reader)
    }

    fn approach_extent(&self, space: &Rc<S>) {
        let position = self.head.position();
        if position.page != self.head.end() {
            let extent = space.clone().load_extent(position.page);
            if let Some(Ok(extent)) = extent.outcome() {
                self.head.enter(extent.clone());
            }
        }
    }

    async fn give_way(&self) -> Result<(), Fault> {
        let rest = self.space().host().give_way(Priority::DEFAULT_YIELD);
        match rest {
            None => Ok(()),
            Some(rest) => rest.await,
        }
    }

    async fn rest_after(&self, chore: Chore) -> Result<(), Fault> {
        match self.codec.family().tire(chore) {
            Stamina::Fresh => Ok(()),
            Stamina::Spent => {
                let rest = self.space().host().pause(0.0, Priority::DEFAULT_DELAY);
                rest.await
            }
        }
    }

    async fn write(self: Rc<Self>, end: End, record: C::Record) -> Result<(), Fault> {
        let writer = self.writer(end);
        let size = self.codec.size(&record);
        let crowded = writer.gate.is_busy();
        let mut room = writer.room_for(self.space().host(), size);
        let pass = match (crowded, room) {
            (false, Room::Here) => None,
            (true, _) | (false, Room::NewPage) => Some(writer.gate.enter().pass().await?),
        };
        if crowded {
            room = writer.room_for(self.space().host(), size);
        }
        if let Room::NewPage = room {
            let page = self.next_page(writer).await?;
            self.turn_page(writer, page);
        }
        writer.put(&self.codec, &record);
        self.adjust(Counts {
            pages: 0,
            records: 1,
        });
        if let Some(pass) = pass {
            self.rest_after(Chore::Write).await?;
            pass.release();
        }
        Ok(())
    }

    async fn next_page(&self, writer: &Writer<S::Page>) -> Result<PageId, Fault> {
        let following = writer.link().and_then(|link| link.place.following());
        let allocation = match (self.binding.shape, following) {
            (Shape::Scattered, _) => self.space().allocate(),
            (Shape::Extents, Some(page)) => Eventual::ready(page),
            (Shape::Extents, None) => self.space().allocate_extent(self.binding.queue),
        };
        allocation.await
    }

    fn turn_page(&self, writer: &Writer<S::Page>, page: PageId) {
        let space = self.space();
        let finished = writer.page_id();
        let reach = writer
            .finish(&space, Position { page, offset: 0 })
            .map_or(Reach::UNKNOWN, |link| Reach::after(link.place, finished));
        writer.open(&space, &self.binding, page, reach);
        self.adjust(Counts {
            pages: 1,
            records: 0,
        });
    }

    fn read(
        self: &Rc<Self>,
        reader: Rc<Reader<S::Page>>,
        limit: Option<C::Record>,
        purpose: Purpose,
    ) -> Eventual<Option<C::Record>> {
        match (reader.is_exhausted(), reader.gate.is_busy()) {
            (true, _) => Eventual::ready(None),
            (false, true) => Eventual::launch(self.clone().read_in_turn(reader, limit, purpose)),
            (false, false) => match self.step(&reader, limit.as_ref(), purpose) {
                Err(fault) => Eventual::settled(Err(fault)),
                Ok(Step::Exhausted | Step::BeyondLimit) => Eventual::ready(None),
                Ok(Step::Taken(taken)) => Eventual::ready(Some(taken.record)),
                Ok(Step::Loading(_)) => {
                    Eventual::launch(self.clone().read_in_turn(reader, limit, purpose))
                }
            },
        }
    }

    async fn read_in_turn(
        self: Rc<Self>,
        reader: Rc<Reader<S::Page>>,
        limit: Option<C::Record>,
        purpose: Purpose,
    ) -> Result<Option<C::Record>, Fault> {
        let pass = reader.gate.enter().pass().await?;
        let mut step = self.step(&reader, limit.as_ref(), purpose)?;
        while let Step::Loading(loading) = step {
            loading.await?;
            step = self.step(&reader, limit.as_ref(), purpose)?;
        }
        let record = match step {
            Step::Taken(taken) => Some(taken.record),
            Step::Exhausted | Step::BeyondLimit | Step::Loading(_) => None,
        };
        self.rest_after(Chore::Read).await?;
        pass.release();
        Ok(record)
    }

    fn step(
        &self,
        reader: &Reader<S::Page>,
        limit: Option<&C::Record>,
        purpose: Purpose,
    ) -> Result<Step<C::Record, S::Page>, Fault> {
        let step = reader.step(&self.space(), &self.codec, limit)?;
        if let (Purpose::Pop, Step::Taken(taken)) = (purpose, &step) {
            self.adjust(Counts {
                pages: -(taken.spent.iter().count() as i64),
                records: -1,
            });
            taken.spent.iter().for_each(|spent| self.recycle(spent));
        }
        Ok(step)
    }

    fn recycle(&self, spent: &Spent) {
        match (self.binding.shape, spent.place.is_last()) {
            (Shape::Scattered, _) => self.space().recycle(spent.page),
            (Shape::Extents, false) => {}
            (Shape::Extents, true) => {
                let start = spent.page.minus(self.binding.extent_pages).plus(1);
                self.space().recycle_extent(start);
            }
        }
    }

    fn progress(&self, position: Position, end: PageId) -> Work {
        match !position.page.exists() || position.page == end {
            true => Work::Finished,
            false => Work::Pending,
        }
    }

    fn read_extent(
        &self,
        space: &Rc<S>,
        extent: &S::Page,
        start: Position,
        end: PageId,
    ) -> Result<Batch<C::Record>, Fault> {
        let mut batch = Batch {
            records: Vec::new(),
            next: start,
        };
        let mut place = 0;
        let mut progress = Work::Pending;
        while let Work::Pending = progress {
            let leaf = Leaf(space.page_of_extent(extent, place)?);
            verify(&leaf.0, batch.next.page)
                .map_err(|fault| space.condemn(batch.next.page, fault))?;
            let link = leaf.link();
            let records = leaf
                .records(&self.codec, batch.next.offset)
                .ok_or_else(|| Fault::violated(RECORDS_FILL_THEIR_PAGE))?;
            batch.records.extend(records);
            batch.next = link.next;
            place += 1;
            progress = match link.place.is_last() {
                true => Work::Finished,
                false => self.progress(batch.next, end),
            };
        }
        Ok(batch)
    }

    fn is_busy(&self) -> bool {
        let gates = [&self.front.gate, &self.head.gate, &self.back.gate];
        let tail_pending = self
            .fresh_tail
            .borrow()
            .as_ref()
            .is_some_and(|tail| !tail.is_settled());
        tail_pending || gates.iter().any(|gate| gate.is_busy())
    }

    fn quiet(&self) -> Eventual<()> {
        let tail = self.fresh_tail.borrow().clone();
        let front = self.front.gate.quiet();
        let head = self.head.gate.quiet();
        let back = self.back.gate.quiet();
        front
            .and(head)
            .and(back)
            .and(tail.map_or(Eventual::ready(()), settled))
    }

    fn prepare_tail(&self) -> Result<Work, Fault> {
        let fresh_tail = self.fresh_tail.borrow().clone();
        match fresh_tail {
            Some(tail) => match tail.outcome() {
                Some(Err(fault)) => Err(*fault),
                Some(Ok(_)) | None => Ok(Work::Finished),
            },
            None => Ok(self.plan_tail()),
        }
    }

    fn plan_tail(&self) -> Work {
        let place = self
            .back
            .link()
            .expect("the tail page is open between flushes")
            .place;
        match (self.back.tail(), self.binding.shape, place.following()) {
            (Tail::Clean, Shape::Scattered, _) => Work::Finished,
            (Tail::Clean, Shape::Extents, _) => {
                self.reach.set(Reach::Within(place.last));
                Work::Finished
            }
            (Tail::Dirty, Shape::Scattered, _) => self.expect_tail(self.space().allocate()),
            (Tail::Dirty, Shape::Extents, Some(page)) => {
                self.reach.set(Reach::Within(place.last));
                self.expect_tail(Eventual::ready(page))
            }
            (Tail::Dirty, Shape::Extents, None) => {
                self.reach.set(Reach::Fresh);
                self.expect_tail(self.space().allocate_extent(self.binding.queue))
            }
        }
    }

    fn expect_tail(&self, tail: Eventual<PageId>) -> Work {
        self.fresh_tail.replace(Some(tail));
        Work::Pending
    }
}

fn settled(tail: Eventual<PageId>) -> Eventual<()> {
    match tail.is_settled() {
        true => Eventual::ready(()),
        false => Eventual::launch(async move {
            tail.await.ok();
            Ok(())
        }),
    }
}

fn verify(page: &impl Page, id: PageId) -> Result<(), Fault> {
    page.reveal();
    page.read(|bytes| envelope::Envelope::of(bytes)?.verify_header(id))?;
    envelope::open_payload(page, id)
}
