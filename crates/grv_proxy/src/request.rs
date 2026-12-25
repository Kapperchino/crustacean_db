use crustacean_ratekeeper::tag::Tag;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Urgency {
    Batch,
    Normal,
    Immediate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Causality {
    Strict,
    Risky,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    Latest,
    KnownCommitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tagging {
    Untagged,
    Tagged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    NoRoom,
    BatchThrottled,
    TagThrottled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Label {
    pub tag: Tag,
    pub count: u32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Facts {
    pub urgency: Urgency,
    pub causality: Causality,
    pub freshness: Freshness,
    pub tagging: Tagging,
    pub transactions: i64,
    pub asked_at: f64,
    pub held_for: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mark(pub [u64; 2]);

pub trait Request: 'static {
    fn facts(&self) -> Facts;
    fn enter(&self);
    fn label(&self) -> Label;
    fn note_throttling(&self, waited: f64);
    fn attach(&self, mark: Option<Mark>) -> Option<Mark>;
    fn refuse(self, refusal: Refusal);
}

#[derive(Debug)]
pub struct Ticket<R> {
    pub facts: Facts,
    pub request: R,
}

impl<R: Request> From<R> for Ticket<R> {
    fn from(request: R) -> Self {
        Self {
            facts: request.facts(),
            request,
        }
    }
}

impl<R: Request> Ticket<R> {
    pub fn throttled(mut self, waited: f64) -> Self {
        self.request.note_throttling(waited);
        self.facts.held_for = waited;
        self
    }
}
