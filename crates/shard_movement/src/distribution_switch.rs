use crate::identity::Id;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distribution {
    On,
    OffFor(Id),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    TurnOn,
    TurnOff,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Refused,
    Switched,
}

impl Distribution {
    pub fn switch(&mut self, request: Request, snapshot: Id) -> Answer {
        let next = match (*self, request) {
            (Self::On, Request::TurnOff) => Some(Self::OffFor(snapshot)),
            (Self::OffFor(holder), Request::TurnOn) if holder == snapshot => Some(Self::On),
            _ => None,
        };
        match next {
            None => Answer::Refused,
            Some(next) => {
                *self = next;
                Answer::Switched
            }
        }
    }
}
