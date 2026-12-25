use std::rc::Rc;

use bytes::Bytes;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, tasks::checkpoint};
use futures::{Stream, TryStreamExt};

use crate::{
    ask::Ask,
    codec::Coded,
    generation::Generation,
    register::{Decision, Promise, Register, Snapshot},
    store::Store,
};

pub struct ReadRegister {
    pub key: Bytes,
    pub generation: Generation,
    pub sender: Bytes,
}

impl Coded for ReadRegister {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.generation.write(output);
        self.sender.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            generation: Generation::read(input)?,
            sender: Bytes::read(input)?,
        })
    }
}

pub struct WriteRegister {
    pub key: Bytes,
    pub value: Bytes,
    pub generation: Generation,
    pub sender: Bytes,
}

impl Coded for WriteRegister {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.value.write(output);
        self.generation.write(output);
        self.sender.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            value: Bytes::read(input)?,
            generation: Generation::read(input)?,
            sender: Bytes::read(input)?,
        })
    }
}

pub enum RegisterRequest {
    Read(Ask<ReadRegister, Snapshot>),
    Write(Ask<WriteRegister, Generation>),
}

pub struct Registry<H, S> {
    host: H,
    store: Rc<S>,
}

impl<H: Host, S: Store> Registry<H, S> {
    pub fn new(host: H, store: Rc<S>) -> Self {
        Self { host, store }
    }

    pub async fn serve(
        self,
        requests: impl Stream<Item = Result<RegisterRequest, Fault>>,
    ) -> Result<(), Fault> {
        requests.try_for_each(|request| self.handle(request)).await
    }

    async fn handle(&self, request: RegisterRequest) -> Result<(), Fault> {
        match request {
            RegisterRequest::Read(ask) => self.read(ask).await,
            RegisterRequest::Write(ask) => self.write(ask).await,
        }?;
        checkpoint().await;
        Ok(())
    }

    async fn read(&self, ask: Ask<ReadRegister, Snapshot>) -> Result<(), Fault> {
        let ReadRegister {
            key,
            generation,
            sender,
        } = ask.question;
        self.host.report(
            Event::info(c"GenerationRegReadRequest")
                .detail(c"From", &sender)
                .detail(c"K", &key),
        );
        let stored = self.store.read(&key).await?;
        let size = stored.as_ref().map_or(-1, |stored| stored.len() as i64);
        let register = Register::stored(stored, &self.host)?;
        self.host.report(
            Event::info(c"GenerationRegReadReply")
                .detail(c"RVSize", size)
                .detail(c"VWG", register.written.number as i64),
        );
        let register = match register.promise(generation) {
            Promise::Unchanged(register) => register,
            Promise::Raised(register) => self.save(&key, register).await?,
        };
        ask.reply.answer(Snapshot(register));
        Ok(())
    }

    async fn write(&self, ask: Ask<WriteRegister, Generation>) -> Result<(), Fault> {
        let WriteRegister {
            key,
            value,
            generation,
            sender,
        } = ask.question;
        let register = Register::stored(self.store.read(&key).await?, &self.host)?;
        let newest = match register.accept(generation, value) {
            Decision::Accepted(register) => {
                let saved = self.save(&key, register).await?;
                self.host.report(
                    Event::info(c"GenerationRegWrote")
                        .detail(c"From", &sender)
                        .detail(c"Key", &key)
                        .detail(c"ReqGen", generation.number as i64)
                        .detail(c"Returning", saved.written.number as i64),
                );
                saved.written
            }
            Decision::Refused(register) => {
                self.host.report(
                    Event::info(c"GenerationRegWriteFail")
                        .detail(c"From", &sender)
                        .detail(c"Key", &key)
                        .detail(c"ReqGen", generation.number as i64)
                        .detail(c"ReadGen", register.promised.number as i64)
                        .detail(c"WriteGen", register.written.number as i64),
                );
                register.newest()
            }
        };
        ask.reply.answer(newest);
        Ok(())
    }

    async fn save(&self, key: &Bytes, register: Register) -> Result<Register, Fault> {
        self.store.set(key, &register.document())?;
        self.store.commit().await?;
        Ok(register)
    }
}
