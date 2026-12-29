use std::{cell::RefCell, io::IoSlice};

use bytes::{Buf, Bytes};
use crustacean_native_network::link::TcpLink;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_transport::station::Link;
use crustacean_web::connection::{Connection, Letter, WireId};

#[derive(Clone)]
pub struct NativeWire(pub TcpLink);

struct Unsent {
    header: Bytes,
    content: Bytes,
}

pub struct NativeLetter(RefCell<Unsent>);

impl Letter for NativeLetter {
    fn is_sent(&self) -> bool {
        let unsent = self.0.borrow();
        unsent.header.is_empty() && unsent.content.is_empty()
    }
}

impl Connection for NativeWire {
    type Letter = NativeLetter;

    fn id(&self) -> WireId {
        WireId(self.0.id())
    }

    fn peer(&self) -> String {
        self.0.far_end().to_string()
    }

    fn read(&self, limit: usize) -> Result<Bytes, Fault> {
        let mut received = vec![0; limit];
        let bytes = self.0.take(&mut received)?;
        received.truncate(bytes);
        Ok(received.into())
    }

    fn readable(&self) -> Operation<()> {
        self.0.readable()
    }

    fn write(&self, header: &Bytes, content: &Bytes) -> NativeLetter {
        NativeLetter(RefCell::new(Unsent {
            header: header.clone(),
            content: content.clone(),
        }))
    }

    fn send(&self, letter: &NativeLetter, limit: usize) -> Result<usize, Fault> {
        let mut unsent = letter.0.borrow_mut();
        let Unsent { header, content } = &mut *unsent;
        let first = header.len().min(limit);
        let second = content.len().min(limit - first);
        let chunks = [&header[..first], &content[..second]].map(IoSlice::new);
        let sent = self.0.write(&chunks)?;
        let of_header = sent.min(first);
        header.advance(of_header);
        content.advance(sent - of_header);
        Ok(sent)
    }

    fn writable(&self) -> Operation<()> {
        self.0.writable()
    }

    fn greet(&self) -> Operation<()> {
        self.0.connect_handshake()
    }

    fn close(&self) {
        self.0.close();
    }
}
