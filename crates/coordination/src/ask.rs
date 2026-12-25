use crustacean_runtime::fault::Fault;

pub struct Reply<A>(Box<dyn FnOnce(Result<A, Fault>)>);

impl<A> Reply<A> {
    pub fn new(deliver: impl FnOnce(Result<A, Fault>) + 'static) -> Self {
        Self(Box::new(deliver))
    }

    pub fn answer(self, answer: A) {
        (self.0)(Ok(answer));
    }

    pub fn refuse(self, fault: Fault) {
        (self.0)(Err(fault));
    }
}

pub struct Ask<Q, A> {
    pub question: Q,
    pub reply: Reply<A>,
}
