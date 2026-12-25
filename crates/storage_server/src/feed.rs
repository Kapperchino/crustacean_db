#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Audience<'a> {
    begin: &'a [u8],
    end: &'a [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clip<'a> {
    Outside,
    Whole,
    Part { begin: &'a [u8], end: &'a [u8] },
}

impl<'a> Audience<'a> {
    pub fn new(begin: &'a [u8], end: &'a [u8]) -> Self {
        Self { begin, end }
    }

    pub fn clip_key(&self, key: &[u8]) -> Clip<'a> {
        match self.begin <= key && key < self.end {
            true => Clip::Whole,
            false => Clip::Outside,
        }
    }

    pub fn clip_range(&self, begin: &'a [u8], end: &'a [u8]) -> Clip<'a> {
        let overlaps = begin < self.end && self.begin < end;
        let starts_early = begin < self.begin;
        let ends_late = self.end < end;
        match (overlaps, starts_early, ends_late) {
            (false, _, _) => Clip::Outside,
            (true, false, false) => Clip::Whole,
            (true, true, false) => Clip::Part {
                begin: self.begin,
                end,
            },
            (true, false, true) => Clip::Part {
                begin,
                end: self.end,
            },
            (true, true, true) => Clip::Part {
                begin: self.begin,
                end: self.end,
            },
        }
    }
}
