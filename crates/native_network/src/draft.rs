use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_transport::station::{Draft, Reliability};

use crate::peer::Outbox;

pub struct NativeDraft {
    outbox: Rc<Outbox>,
    header: usize,
    packet: BytesMut,
    reliability: Reliability,
}

pub struct Promise {
    outbox: Rc<Outbox>,
    ticket: Option<u64>,
}

impl Promise {
    pub fn release(&self) {
        self.ticket
            .iter()
            .for_each(|ticket| self.outbox.release(*ticket));
    }
}

impl NativeDraft {
    pub fn new(
        outbox: &Rc<Outbox>,
        header: usize,
        chunks: [&[u8]; 2],
        reliability: Reliability,
    ) -> Self {
        let len: usize = chunks.iter().map(|chunk| chunk.len()).sum();
        let mut packet = BytesMut::with_capacity(header + len);
        packet.put_bytes(0, header);
        chunks.iter().for_each(|chunk| packet.put_slice(chunk));
        Self {
            outbox: outbox.clone(),
            header,
            packet,
            reliability,
        }
    }
}

impl Draft for NativeDraft {
    type Promise = Promise;

    fn len(&self) -> usize {
        self.packet.len() - self.header
    }

    fn visit(&self, chunk: &mut dyn FnMut(&[u8])) {
        chunk(&self.packet[self.header..]);
    }

    fn seal(mut self, header: &[u8]) -> Promise {
        self.packet[..header.len()].copy_from_slice(header);
        let packet: Bytes = self.packet.freeze();
        let ticket = match self.reliability {
            Reliability::Once => None,
            Reliability::UntilCancelled => Some(self.outbox.promise(packet.clone())),
        };
        self.outbox.push(packet);
        Promise {
            outbox: self.outbox,
            ticket,
        }
    }
}
