use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Within,
    Last,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Partial,
    Whole,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    New(Progress),
    Repeated(Progress),
}

#[derive(Default)]
pub struct Assembly {
    received: BTreeSet<i64>,
    parts: Option<i64>,
}

impl Assembly {
    pub fn receive(&mut self, sequence: i64, place: Place) -> Part {
        match self.received.insert(sequence) {
            true => {
                self.parts = match place {
                    Place::Within => self.parts,
                    Place::Last => Some(sequence + 1),
                };
                Part::New(self.progress())
            }
            false => Part::Repeated(self.progress()),
        }
    }

    fn progress(&self) -> Progress {
        match self.parts == Some(self.received.len() as i64) {
            true => Progress::Whole,
            false => Progress::Partial,
        }
    }
}
