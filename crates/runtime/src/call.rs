use crate::fault::Fault;

pub trait Answer<T>: 'static {
    fn send(self, reply: T);
    fn withhold(self);
}

#[derive(Clone, Debug)]
pub struct Call<Q, A> {
    pub question: Q,
    pub answer: A,
}

pub type Arrival<Q, A> = Result<Call<Q, A>, Fault>;
