use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::{Bytes, BytesMut};
use crustacean_runtime::{
    actor::Actor,
    fault::Fault,
    permits::{Permit, Permits},
    priority::Priority,
    promise::{Promise, Promised},
};
use futures::future::{Either, select};

use crate::{
    blob::{
        bucket::{Bucket, Part, PartName},
        endpoint::Store,
        knobs::Knob,
    },
    connection::Network,
    faults::OUT_OF_SEQUENCE,
};

struct Sent {
    number: usize,
    tag: Actor<String>,
}

struct Draft {
    pending: BytesMut,
    sent: Vec<Sent>,
    finishing: Option<Promised<()>>,
}

type HostOf<S> = <S as Network>::Host;

pub struct Upload<S: Store> {
    bucket: Bucket<S>,
    object: String,
    part_bytes: usize,
    written: Cell<i64>,
    slots: Rc<Permits<HostOf<S>>>,
    id: RefCell<Option<Rc<Actor<String>>>>,
    failed: Promise<()>,
    draft: RefCell<Draft>,
    finisher: RefCell<Option<Actor<()>>>,
}

impl<S: Store> Upload<S> {
    pub fn start(bucket: Bucket<S>, object: String) -> Self {
        let endpoint = &bucket.endpoint;
        let host = endpoint.store.host().clone();
        Self {
            part_bytes: endpoint.knob(Knob::MultipartMinPartSize) as usize,
            slots: Permits::new(host, endpoint.knob(Knob::ConcurrentWritesPerFile)),
            bucket,
            object,
            written: Cell::new(0),
            id: RefCell::new(None),
            failed: Promise::default(),
            draft: RefCell::new(Draft {
                pending: BytesMut::new(),
                sent: Vec::new(),
                finishing: None,
            }),
            finisher: RefCell::new(None),
        }
    }

    pub fn object(&self) -> &str {
        &self.object
    }

    pub fn bytes(&self) -> i64 {
        self.written.get()
    }

    pub fn accept(&self, offset: i64, bytes: usize) -> Result<(), Fault> {
        let is_open = self.draft.borrow().finishing.is_none();
        let is_next = is_open && offset == self.written.get();
        is_next.then_some(()).ok_or(OUT_OF_SEQUENCE)?;
        self.written.set(offset + bytes as i64);
        Ok(())
    }

    pub async fn write(self: Rc<Self>, content: Bytes) -> Result<(), Fault> {
        let upload = self.clone();
        let writing = Actor::launch(async move { upload.fill(content).await });
        match select(self.failed.promised(), writing).await {
            Either::Left((failed, _)) => failed,
            Either::Right((written, _)) => written,
        }
    }

    async fn fill(self: Rc<Self>, mut content: Bytes) -> Result<(), Fault> {
        let mut room = self.room();
        while content.len() >= room {
            let part = content.split_to(room);
            self.draft.borrow_mut().pending.extend_from_slice(&part);
            self.clone().send_part().await?;
            room = self.room();
        }
        self.draft.borrow_mut().pending.extend_from_slice(&content);
        Ok(())
    }

    fn room(&self) -> usize {
        self.part_bytes - self.draft.borrow().pending.len()
    }

    async fn send_part(self: Rc<Self>) -> Result<(), Fault> {
        let slots = self.slots.clone();
        let slot = slots.take(1, Priority::DEFAULT_YIELD).await?;
        let content = self.draft.borrow_mut().pending.split().freeze();
        let number = self.draft.borrow().sent.len() + 1;
        let tag = Actor::launch(self.clone().deliver(number, content, slot));
        self.draft.borrow_mut().sent.push(Sent { number, tag });
        Ok(())
    }

    async fn deliver(
        self: Rc<Self>,
        number: usize,
        content: Bytes,
        _slot: Permit<HostOf<S>>,
    ) -> Result<String, Fault> {
        let sending = Box::pin(async {
            let sealed = content.into();
            let name = PartName {
                object: self.object.clone(),
                upload: self.id().await?,
                number,
            };
            self.bucket.upload_part(&name, sealed).await
        });
        let sent = match select(sending, self.failed.promised()).await {
            Either::Left((tag, _)) => tag,
            Either::Right((failed, _)) => failed.and(Err(Fault::CANCELLED)),
        };
        sent.inspect_err(|fault| self.failed.settle(Err(*fault)))
    }

    async fn id(&self) -> Result<String, Fault> {
        let known = self.id.borrow().clone();
        let id = known.unwrap_or_else(|| {
            let (bucket, object) = (self.bucket.clone(), self.object.clone());
            let begun = Actor::launch(async move { bucket.begin_upload(&object).await });
            self.id.borrow_mut().insert(Rc::new(begun)).clone()
        });
        id.promised().await
    }

    pub fn finish(self: &Rc<Self>) -> Promised<()> {
        let finishing = self.draft.borrow().finishing.clone();
        finishing.unwrap_or_else(|| {
            let promise = Promise::default();
            self.draft.borrow_mut().finishing = Some(promise.promised());
            let conclusion = Rc::downgrade(self);
            let settled = promise.clone();
            let concluding = Actor::launch(async move {
                let upload = conclusion.upgrade().ok_or(Fault::CANCELLED)?;
                settled.settle(upload.conclude().await);
                Ok(())
            });
            self.finisher.replace(Some(concluding));
            promise.promised()
        })
    }

    async fn conclude(self: Rc<Self>) -> Result<(), Fault> {
        let is_whole = self.draft.borrow().sent.is_empty();
        match is_whole {
            true => {
                let content = self.draft.borrow_mut().pending.split().freeze();
                self.bucket.write_sealed(&self.object, content.into()).await
            }
            false => {
                let is_pending = !self.draft.borrow().pending.is_empty();
                if is_pending {
                    self.clone().send_part().await?;
                }
                let sent = std::mem::take(&mut self.draft.borrow_mut().sent);
                let mut parts = Vec::new();
                for Sent { number, tag } in sent {
                    let tag = tag.await?;
                    parts.push(Part { number, tag });
                }
                let id = self.id().await?;
                self.bucket.finish_upload(&self.object, &id, &parts).await
            }
        }
    }

    pub fn abandon(&self) {
        let finisher = self.finisher.take();
        drop(finisher);
        let sent = std::mem::take(&mut self.draft.borrow_mut().sent);
        drop(sent);
        let id = self.id.take();
        drop(id);
    }
}
