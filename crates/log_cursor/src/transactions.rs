use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
    task::Poll,
};

use crustacean_core::{error::ErrorCode, tag::Locality, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority,
};
use futures::{FutureExt, TryFutureExt, poll};

use crate::{
    buffered::PoppedData,
    cursor::Shared,
    launched::{Launched, first},
    message::Page,
    network::Signal,
    position::Position,
};

const EARLY_RESET: Site = Site {
    component: "fdbserver/LogSystemDiskQueueAdapter.actor.cpp",
    number: 101,
};
const EARLY_RESET_ODDS: Odds = Odds::Chance(0.01);
const NOWHERE: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Locale {
    pub primary: Locality,
    pub secondary: Locality,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct View {
    pub begin: Version,
    pub locality: Locality,
    pub local_end: Version,
    pub popped_data: PoppedData,
}

pub trait LogSystem: 'static {
    type Page: Page;
    type Signal: Signal;

    fn end(&self) -> Result<Version, Fault>;
    fn peek(&self, view: View) -> Result<Shared<Self::Page>, Fault>;
    fn locale(&self) -> Option<Locale>;
    fn next_locale_change(&self) -> Option<Self::Signal>;
}

#[derive(Clone, Copy, Debug)]
pub struct Patience {
    pub first: f64,
    pub later: f64,
}

#[derive(Clone, Copy)]
enum Vantage {
    Primary,
    Anywhere,
    Secondary,
}

enum Step {
    Enough,
    Ended,
    Waiting,
    Available,
}

enum News {
    More,
    Moved(Unfinished),
    Impatient,
}

type Unfinished = Option<Launched<()>>;

#[derive(Default)]
struct Pieces {
    contents: VecDeque<Vec<u8>>,
    consumed: usize,
    size: usize,
}

struct Recovery<S: LogSystem> {
    system: RefCell<Option<S>>,
    cursor: RefCell<Shared<S::Page>>,
    moved: RefCell<Option<S::Signal>>,
    switches: Cell<u32>,
    start: Version,
    reached: Cell<Version>,
    queued_from: Cell<Version>,
    pieces: RefCell<Pieces>,
    recovered: Cell<usize>,
    resets: Cell<u32>,
}

#[derive(Default)]
struct Outbox {
    blocks: Vec<Vec<u8>>,
    popped: Version,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Parcel {
    pub blocks: Vec<Vec<u8>>,
    pub popped: Version,
}

pub struct TransactionLog<H, S: LogSystem> {
    host: H,
    patience: Patience,
    block_bytes: usize,
    start: Version,
    recovery: Option<Recovery<S>>,
    outbox: RefCell<Outbox>,
}

impl Vantage {
    fn view(self, locale: Option<Locale>, begin: Version, popped_data: PoppedData) -> View {
        let (locality, local_end) = match (self, locale) {
            (Self::Primary, Some(locale)) => (locale.primary, locale.known_committed),
            (Self::Secondary, Some(locale)) => (locale.secondary, locale.known_committed),
            (Self::Anywhere, _) | (_, None) => (Locality::INVALID, NOWHERE),
        };
        View {
            begin,
            locality,
            local_end,
            popped_data,
        }
    }
}

impl Pieces {
    fn push(&mut self, piece: &[u8]) {
        self.size += piece.len();
        self.contents.push_back(piece.to_vec());
    }

    fn take(&mut self, bytes: usize) -> Vec<u8> {
        let wanted = bytes.min(self.size);
        let mut taken = Vec::with_capacity(wanted);
        while taken.len() < wanted {
            let rest = &self.contents[0][self.consumed..];
            let part = &rest[..rest.len().min(wanted - taken.len())];
            taken.extend_from_slice(part);
            self.consume(part.len());
        }
        self.size -= wanted;
        taken
    }

    fn consume(&mut self, bytes: usize) {
        self.consumed += bytes;
        if self
            .contents
            .pop_front_if(|front| front.len() == self.consumed)
            .is_some()
        {
            self.consumed = 0;
        }
    }
}

impl<S: LogSystem> Recovery<S> {
    fn start(system: S, start: Version) -> Result<Self, Fault> {
        let moved = system.next_locale_change();
        let view = Vantage::Primary.view(system.locale(), start, PoppedData::Discarded);
        let cursor = system.peek(view)?;
        Ok(Self {
            system: RefCell::new(Some(system)),
            cursor: RefCell::new(cursor),
            moved: RefCell::new(moved),
            switches: Cell::new(0),
            start,
            reached: Cell::new(start),
            queued_from: Cell::new(start),
            pieces: RefCell::default(),
            recovered: Cell::new(0),
            resets: Cell::new(0),
        })
    }

    fn vantage(&self) -> Vantage {
        match self.switches.get() % 3 {
            0 => Vantage::Primary,
            1 => Vantage::Anywhere,
            _ => Vantage::Secondary,
        }
    }

    fn end(&self) -> Result<Version, Fault> {
        self.system
            .borrow()
            .as_ref()
            .map(LogSystem::end)
            .unwrap_or_else(|| Err(Fault::violated("nothing is read after the end of the log")))
    }

    fn look_from(&self, vantage: Vantage) -> Result<(), Fault> {
        let system = self.system.borrow();
        let system = system
            .as_ref()
            .ok_or_else(|| Fault::violated("an ended log is not watched any more"))?;
        let popped_data = match self.recovered.get() {
            0 => PoppedData::Discarded,
            _ => PoppedData::Kept,
        };
        let view = vantage.view(system.locale(), self.reached.get(), popped_data);
        let _previous = self.cursor.replace(system.peek(view)?);
        let moved = match vantage {
            Vantage::Anywhere => None,
            Vantage::Primary | Vantage::Secondary => system.next_locale_change(),
        };
        let _elapsed = self.moved.replace(moved);
        Ok(())
    }

    fn position(&self) -> Position {
        self.cursor.borrow().position()
    }

    fn step(&self, bytes: usize) -> Result<Step, Fault> {
        Ok(match self.pieces.borrow().size >= bytes {
            true => Step::Enough,
            false if self.reached.get() == self.end()? => Step::Ended,
            false => match self.position() {
                Position::Message(_) => Step::Available,
                Position::Clear(_) => Step::Waiting,
            },
        })
    }

    fn take_message(&self) {
        let cursor = self.cursor.borrow();
        let message = cursor.message().expect("the cursor has a message");
        let body = message.body();
        self.recovered.set(self.recovered.get() + body.len());
        self.pieces.borrow_mut().push(body);
        cursor.advance();
        self.note_progress(cursor.position());
    }

    fn note_progress(&self, position: Position) {
        if let Position::Clear(version) = position {
            self.reached.set(version.version);
        }
    }

    fn restart_from(&self, version: Version) -> Result<(), Fault> {
        self.reached.set(version);
        self.queued_from.set(version);
        self.pieces.take();
        self.recovered.set(0);
        self.resets.set(self.resets.get() + 1);
        self.look_from(self.vantage())
    }

    fn finish(&self) {
        let _finished = self.system.take();
    }
}

impl<H: Host, S: LogSystem> TransactionLog<H, S> {
    pub fn recovering(
        host: H,
        system: S,
        start: Version,
        patience: Patience,
        block_bytes: usize,
    ) -> Result<Rc<Self>, Fault> {
        let recovery = Recovery::start(system, start)?;
        Ok(Self::with(
            host,
            Some(recovery),
            start,
            patience,
            block_bytes,
        ))
    }

    pub fn fresh(host: H, start: Version, patience: Patience, block_bytes: usize) -> Rc<Self> {
        Self::with(host, None, start, patience, block_bytes)
    }

    fn with(
        host: H,
        recovery: Option<Recovery<S>>,
        start: Version,
        patience: Patience,
        block_bytes: usize,
    ) -> Rc<Self> {
        Rc::new(Self {
            host,
            patience,
            block_bytes,
            start,
            recovery,
            outbox: RefCell::default(),
        })
    }

    pub fn next_read(&self) -> Version {
        self.recovery
            .as_ref()
            .map_or(self.start, |recovery| recovery.queued_from.get())
    }

    pub async fn read_next(self: Rc<Self>, bytes: usize) -> Result<Vec<u8>, Fault> {
        match &self.recovery {
            None => Ok(Vec::new()),
            Some(recovery) => {
                self.gather(recovery, bytes).await?;
                Ok(recovery.pieces.borrow_mut().take(bytes))
            }
        }
    }

    async fn gather(&self, recovery: &Recovery<S>, bytes: usize) -> Result<(), Fault> {
        let mut step = recovery.step(bytes)?;
        while let Step::Waiting | Step::Available = step {
            match step {
                Step::Waiting => self.wait_for_message(recovery, bytes).await?,
                Step::Available | Step::Enough | Step::Ended => recovery.take_message(),
            }
            step = recovery.step(bytes)?;
        }
        if let Step::Ended = step {
            self.host
                .report(self.describe(recovery, Event::info(c"PeekNextEnd"), bytes)?);
            recovery.finish();
        }
        Ok(())
    }

    async fn wait_for_message(&self, recovery: &Recovery<S>, bytes: usize) -> Result<(), Fault> {
        let mut news = self.next_news(recovery).await?;
        while let News::Moved(_) | News::Impatient = news {
            match news {
                News::Moved(unfinished) => {
                    recovery.look_from(Vantage::Primary)?;
                    drop(unfinished);
                }
                News::Impatient => {
                    recovery.switches.set(recovery.switches.get() + 1);
                    recovery.look_from(recovery.vantage())?;
                }
                News::More => {}
            }
            news = self.next_news(recovery).await?;
        }
        self.report_more(recovery, bytes)?;
        self.check_coverage(recovery)?;
        if recovery.pieces.borrow().size == 0 {
            recovery.queued_from.set(recovery.reached.get());
        }
        let position = recovery.position();
        recovery.note_progress(position);
        match position {
            Position::Clear(_) => self.pause_briefly().await,
            Position::Message(_) => Ok(()),
        }
    }

    async fn next_news(&self, recovery: &Recovery<S>) -> Result<News, Fault> {
        let mut more = recovery.cursor.borrow().more(Priority::TLOG_PEEK_REPLY);
        let moved = recovery.moved.borrow().as_ref().map(Signal::wait);
        let mut moved = moved.unwrap_or_else(|| std::future::pending().boxed_local());
        let seconds = match recovery.switches.get() {
            0 => self.patience.first,
            _ => self.patience.later,
        };
        match poll!(&mut more) {
            Poll::Ready(arrived) => arrived.map(|()| News::More),
            Poll::Pending => match poll!(&mut moved) {
                Poll::Ready(moved) => moved.map(|()| News::Moved(Some(more))),
                Poll::Pending => {
                    let impatient = self.host.pause(seconds, Priority::DEFAULT_DELAY);
                    first(vec![
                        more.map_ok(|()| News::More).boxed_local(),
                        moved.map_ok(|()| News::Moved(None)).boxed_local(),
                        impatient.map_ok(|()| News::Impatient).boxed_local(),
                    ])
                    .await
                }
            },
        }
    }

    async fn pause_briefly(&self) -> Result<(), Fault> {
        match self.host.give_way(Priority::DEFAULT_YIELD) {
            Some(pause) => pause.await,
            None => Ok(()),
        }
    }

    fn check_coverage(&self, recovery: &Recovery<S>) -> Result<(), Fault> {
        let is_untested = recovery.resets.get() == 0;
        let misbehaves = is_untested && self.host.misbehaves(EARLY_RESET, EARLY_RESET_ODDS);
        let popped = recovery.cursor.borrow().popped();
        let restart = match (popped, misbehaves) {
            (Version(0), false) => None,
            (Version(0), true) => Some(recovery.start),
            (popped, _) => Some(popped),
        };
        match restart {
            None => Ok(()),
            Some(version) => {
                self.host.report(
                    Event::new(Severity::Alarm, c"DiskQueueAdapterReset")
                        .detail(c"Version", popped.0)
                        .detail(c"PeekTypeSwitch", i64::from(recovery.switches.get() % 3)),
                );
                recovery.restart_from(version)?;
                Err(Fault::genuine(ErrorCode::DISK_ADAPTER_RESET))
            }
        }
    }

    fn describe(&self, recovery: &Recovery<S>, event: Event, bytes: usize) -> Result<Event, Fault> {
        Ok(event
            .detail(c"Queue", recovery.pieces.borrow().contents.len())
            .detail(c"Bytes", bytes)
            .detail(c"Loc", recovery.reached.get().0)
            .detail(c"End", recovery.end()?.0))
    }

    fn report_more(&self, recovery: &Recovery<S>, bytes: usize) -> Result<(), Fault> {
        let position = recovery.position();
        let event = Event::info(c"PeekNextGetMore").detail(c"Total", recovery.recovered.get());
        self.host.report(
            self.describe(recovery, event, bytes)?
                .detail(c"HasMessage", i64::from(position.has_message()))
                .detail(c"Version", position.version().version.0),
        );
        Ok(())
    }

    pub fn push(&self, contents: &[u8]) {
        let mut outbox = self.outbox.borrow_mut();
        let room = outbox
            .blocks
            .last()
            .map_or(0, |block| self.block_bytes - block.len());
        let (tail, rest) = contents.split_at(room.min(contents.len()));
        outbox
            .blocks
            .last_mut()
            .into_iter()
            .for_each(|block| block.extend_from_slice(tail));
        outbox
            .blocks
            .extend(rest.chunks(self.block_bytes).map(<[u8]>::to_vec));
    }

    pub fn pop(&self, to: Version) {
        let mut outbox = self.outbox.borrow_mut();
        outbox.popped = outbox.popped.max(to);
    }

    pub fn dispatch(&self) -> Parcel {
        let mut outbox = self.outbox.borrow_mut();
        Parcel {
            blocks: std::mem::take(&mut outbox.blocks),
            popped: outbox.popped,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queued(contents: &[&[u8]]) -> Pieces {
        let mut pieces = Pieces::default();
        contents.iter().for_each(|piece| pieces.push(piece));
        pieces
    }

    #[test]
    fn many_small_reads_of_a_large_block_only_copy_what_they_return() {
        let block: Vec<u8> = (0..100_000_u32).map(|byte| byte as u8).collect();
        let mut pieces = queued(&[&block]);
        let stored = pieces.contents[0].as_ptr();
        let mut copied = 0;
        let read: Vec<u8> = (0..block.len().div_ceil(7))
            .flat_map(|_| {
                assert_eq!(pieces.contents[0].as_ptr(), stored);
                let taken = pieces.take(7);
                copied += taken.capacity();
                taken
            })
            .collect();
        assert_eq!(read, block);
        assert_eq!(copied, block.len());
        assert!(pieces.contents.is_empty());
    }

    #[test]
    fn a_read_spans_pieces_and_leaves_the_rest_in_the_last() {
        let mut pieces = queued(&[b"ab", b"", b"cde", b"fgh"]);
        assert_eq!(pieces.take(1), b"a");
        assert_eq!(pieces.take(6), b"bcdefg");
        assert_eq!((pieces.contents.len(), pieces.size), (1, 1));
        assert_eq!(pieces.take(9), b"h");
        assert_eq!((pieces.contents.len(), pieces.size), (0, 0));
        assert_eq!(pieces.take(9), b"");
    }
}
