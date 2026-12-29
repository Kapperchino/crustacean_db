use crustacean_runtime::{fault::Fault, priority::Priority};
use crustacean_wire::uid::Uid;

const SMALLEST: usize = 128;
const HIGH: u64 = 0xffff_ffff_0000_0000;
const STREAM: u64 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Resident<R> {
    token: Uid,
    priority: Priority,
    receiver: Option<R>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Slot<R> {
    Free { next: Option<u32> },
    Taken(Resident<R>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stream<R> {
    pub receiver: R,
    pub priority: Priority,
}

pub struct Directory<R> {
    reserved: usize,
    slots: Vec<Slot<R>>,
    free: Option<u32>,
}

#[derive(Default)]
struct Survey {
    free: Option<u32>,
    adjacent: usize,
    start: Option<usize>,
}

fn at(token: Uid, index: usize) -> Uid {
    Uid {
        first: token.first,
        second: token.second & HIGH | index as u64,
    }
}

fn index(token: Uid) -> usize {
    token.second as u32 as usize
}

impl<R> Slot<R> {
    fn next(&self) -> Option<u32> {
        match self {
            Self::Free { next } => *next,
            Self::Taken(_) => None,
        }
    }
}

impl<R: Copy + PartialEq> Directory<R> {
    pub fn new(reserved: usize) -> Self {
        let vacant = Slot::Taken(Resident {
            token: Uid::default(),
            priority: Priority::ZERO,
            receiver: None,
        });
        Self {
            reserved,
            slots: vec![vacant; reserved],
            free: None,
        }
    }

    pub fn reserve(&mut self, token: Uid, stream: Stream<R>) -> Result<(), Fault> {
        let slot = self.slots.get_mut(index(token));
        let vacant = slot
            .filter(|slot| matches!(slot, Slot::Taken(resident) if resident.receiver.is_none()));
        let slot =
            vacant.ok_or_else(|| Fault::violated("a well-known endpoint is announced once"))?;
        *slot = Slot::Taken(Resident {
            token,
            priority: stream.priority,
            receiver: Some(stream.receiver),
        });
        Ok(())
    }

    pub fn insert(&mut self, token: Uid, stream: Stream<R>) -> Uid {
        let index = self.free.unwrap_or_else(|| self.grow());
        self.free = self.slots[index as usize].next();
        let token = at(token, index as usize);
        self.settle(token, stream);
        token
    }

    pub fn insert_adjacent(&mut self, base: Uid, streams: &[Stream<R>]) -> Vec<Uid> {
        let start = self.adjacent(streams.len());
        let placed = streams.iter().zip(0_u64..).map(|(stream, step)| {
            let token = Uid {
                first: base.first.wrapping_add(step << 32) | STREAM,
                second: base.second,
            };
            let token = at(token, start + step as usize);
            self.settle(token, *stream);
            token
        });
        placed.collect()
    }

    pub fn find(&self, token: Uid) -> Option<R> {
        self.resident(token).and_then(|resident| resident.receiver)
    }

    pub fn priority(&self, token: Uid) -> Option<Priority> {
        self.resident(token).map(|resident| resident.priority)
    }

    pub fn is_unannounced(&self, token: Uid) -> bool {
        let reserved = self.slots[..self.reserved].get(index(token));
        reserved.is_some_and(
            |slot| matches!(slot, Slot::Taken(resident) if resident.receiver.is_none()),
        )
    }

    pub fn remove(&mut self, token: Uid, receiver: R) {
        let index = index(token);
        let is_known = self.find(token) == Some(receiver);
        match self.slots.get_mut(index) {
            Some(Slot::Taken(resident)) if index < self.reserved => resident.receiver = None,
            Some(slot) if is_known => {
                *slot = Slot::Free { next: self.free };
                self.free = Some(index as u32);
            }
            _ => {}
        }
    }

    fn resident(&self, token: Uid) -> Option<&Resident<R>> {
        match self.slots.get(index(token)) {
            Some(Slot::Taken(resident)) if at(resident.token, index(token)) == token => {
                Some(resident)
            }
            _ => None,
        }
    }

    fn settle(&mut self, token: Uid, stream: Stream<R>) {
        self.slots[index(token)] = Slot::Taken(Resident {
            token,
            priority: stream.priority,
            receiver: Some(stream.receiver),
        });
    }

    fn grow(&mut self) -> u32 {
        let first = self.slots.len();
        let end = SMALLEST.max(first * 2);
        let last = self.free;
        let grown = (first + 1..=end).map(|next| Slot::Free {
            next: Some(next as u32).filter(|_| next < end).or(last),
        });
        self.slots.extend(grown);
        first as u32
    }

    fn adjacent(&mut self, wanted: usize) -> usize {
        let mut survey = Survey::default();
        for index in self.reserved..self.slots.len() {
            survey = self.examine(index, wanted, survey);
        }
        self.free = survey.free;
        survey.start.unwrap_or_else(|| {
            let len = self.slots.len() + wanted - survey.adjacent;
            let start = len - wanted;
            if survey.adjacent > 0 {
                self.free = self.slots[start].next();
            }
            self.slots.resize(len, Slot::Free { next: None });
            start
        })
    }

    fn examine(&mut self, index: usize, wanted: usize, survey: Survey) -> Survey {
        match (&mut self.slots[index], survey.start) {
            (Slot::Taken(resident), _) if resident.receiver.is_some() => Survey {
                adjacent: 0,
                ..survey
            },
            (slot, start) => {
                *slot = Slot::Free { next: survey.free };
                let adjacent = survey.adjacent + usize::from(start.is_none());
                let found = start.is_none() && adjacent == wanted;
                let begin = index + 1 - adjacent.min(index + 1);
                match found {
                    true => Survey {
                        free: self.slots[begin].next(),
                        adjacent,
                        start: Some(begin),
                    },
                    false => Survey {
                        free: Some(index as u32),
                        adjacent,
                        start,
                    },
                }
            }
        }
    }
}
