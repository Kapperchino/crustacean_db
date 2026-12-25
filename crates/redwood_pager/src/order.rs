#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Links {
    previous: Option<usize>,
    next: Option<usize>,
}

pub trait Linked {
    fn links(&mut self, place: usize) -> &mut Links;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Order {
    first: Option<usize>,
    last: Option<usize>,
}

impl Order {
    pub fn first(&self) -> Option<usize> {
        self.first
    }

    pub fn append(&mut self, slots: &mut impl Linked, place: usize) {
        *slots.links(place) = Links {
            previous: self.last,
            next: None,
        };
        match self.last {
            Some(last) => slots.links(last).next = Some(place),
            None => self.first = Some(place),
        }
        self.last = Some(place);
    }

    pub fn remove(&mut self, slots: &mut impl Linked, place: usize) {
        let Links { previous, next } = std::mem::take(slots.links(place));
        match previous {
            Some(previous) => slots.links(previous).next = next,
            None => self.first = next,
        }
        match next {
            Some(next) => slots.links(next).previous = previous,
            None => self.last = previous,
        }
    }

    pub fn follow(&mut self, slots: &mut impl Linked, rest: Order) {
        match (self.last, rest.first) {
            (_, None) => {}
            (None, Some(_)) => *self = rest,
            (Some(last), Some(first)) => {
                slots.links(last).next = Some(first);
                slots.links(first).previous = Some(last);
                self.last = rest.last;
            }
        }
    }

    pub fn places(&self, slots: &mut impl Linked) -> Vec<usize> {
        std::iter::successors(self.first, |place| slots.links(*place).next).collect()
    }
}
