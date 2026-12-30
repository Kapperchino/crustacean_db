use std::{collections::BTreeSet, rc::Rc};

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_core::tag::Tag;
use crustacean_log_system::frame::Frame;
use crustacean_wire::{
    greeting::ProtocolVersion,
    interface::{common::SpanContext, proxy::MutationRecord},
    uid::Uid,
};

const PROTOCOL_MESSAGE: u8 = 11;
const SPAN_MESSAGE: u8 = 22;
const FIRST_SUBSEQUENCE: u32 = 1;
const NO_SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

pub trait Logs {
    fn count(&self) -> usize;
    fn router_tag(&self) -> Option<Tag>;
    fn state_tag(&self) -> Tag;
    fn places(&self, tags: &[Tag]) -> Vec<usize>;
}

pub fn encoded(mutation: MutationRecord) -> Bytes {
    let MutationRecord {
        kind,
        first,
        second,
    } = mutation.abbreviated();
    let mut encoded = BytesMut::with_capacity(9 + first.len() + second.len());
    encoded.put_u8(kind);
    [first, second].iter().for_each(|text| {
        encoded.put_u32_le(text.len() as u32);
        encoded.put_slice(text);
    });
    encoded.freeze()
}

fn introduction(span: &SpanContext) -> Bytes {
    let mut message = BytesMut::new();
    message.put_u8(SPAN_MESSAGE);
    message.put_slice(&span.trace.to_bytes());
    message.put_u64_le(span.span);
    message.put_u8(span.flags);
    message.freeze()
}

pub struct Outgoing<L> {
    logs: Rc<L>,
    parcels: Vec<BytesMut>,
    next_tags: Vec<Tag>,
    tags: Vec<Tag>,
    places: Vec<usize>,
    introduced: BTreeSet<usize>,
    introduction: Bytes,
    subsequence: u32,
}

impl<L: Logs> Outgoing<L> {
    pub fn through(logs: Rc<L>) -> Self {
        Self {
            parcels: vec![BytesMut::new(); logs.count()],
            logs,
            next_tags: Vec::new(),
            tags: Vec::new(),
            places: Vec::new(),
            introduced: BTreeSet::new(),
            introduction: introduction(&NO_SPAN),
            subsequence: FIRST_SUBSEQUENCE,
        }
    }

    pub fn begin_transaction(&mut self, span: &SpanContext) {
        self.introduction = introduction(span);
        self.introduced.clear();
    }

    pub fn address(&mut self, tags: impl IntoIterator<Item = Tag>) {
        self.next_tags.extend(tags);
    }

    pub fn write_mutation(&mut self, mutation: MutationRecord) {
        self.choose_places();
        self.introduce();
        self.write(&encoded(mutation));
    }

    pub fn write_protocol(&mut self) {
        assert!(
            self.introduced.is_empty(),
            "a protocol is told before a transaction"
        );
        self.choose_places();
        let version = ProtocolVersion::PLAIN.0.to_le_bytes();
        self.write(&[&[PROTOCOL_MESSAGE][..], &version].concat());
    }

    pub fn write_state(&mut self, messages: &[Bytes]) {
        if !messages.is_empty() {
            self.next_tags.push(self.logs.state_tag());
            self.choose_places();
        }
        messages.iter().for_each(|message| self.write(message));
    }

    pub fn finish(self) -> Vec<Bytes> {
        self.parcels.into_iter().map(BytesMut::freeze).collect()
    }

    fn choose_places(&mut self) {
        let next = std::mem::take(&mut self.next_tags);
        self.tags = self.logs.router_tag().into_iter().chain(next).collect();
        self.places = self.logs.places(&self.tags);
    }

    fn introduce(&mut self) {
        let places = self.places.iter().copied();
        let new: Vec<usize> = places
            .filter(|place| self.introduced.insert(*place))
            .collect();
        if !new.is_empty() {
            let message = self.introduction.clone();
            self.send(&new, &message);
        }
    }

    fn write(&mut self, message: &[u8]) {
        let places = self.places.clone();
        self.send(&places, message);
    }

    fn send(&mut self, places: &[usize], message: &[u8]) {
        let frame = Frame {
            subsequence: self.subsequence,
            tags: &self.tags,
            message_length: message.len(),
        };
        let header = frame.header();
        self.subsequence += 1;
        places.iter().for_each(|place| {
            let parcel = &mut self.parcels[*place];
            parcel.extend_from_slice(&header);
            parcel.extend_from_slice(message);
        });
    }
}

#[cfg(test)]
mod tests {
    use crustacean_core::{key::KeyRange, tag::Locality};

    use super::*;

    struct TwoLogs;

    impl Logs for TwoLogs {
        fn count(&self) -> usize {
            2
        }

        fn router_tag(&self) -> Option<Tag> {
            None
        }

        fn state_tag(&self) -> Tag {
            Tag {
                locality: Locality::TRANSACTION_STATE,
                id: 1,
            }
        }

        fn places(&self, tags: &[Tag]) -> Vec<usize> {
            let mut places: Vec<usize> = tags.iter().map(|tag| usize::from(tag.id) % 2).collect();
            places.sort_unstable();
            places.dedup();
            places
        }
    }

    const SPAN: SpanContext = SpanContext {
        trace: Uid {
            first: 1,
            second: 2,
        },
        span: 3,
        flags: 1,
    };

    fn tag(id: u16) -> Tag {
        Tag {
            locality: Locality(0),
            id,
        }
    }

    fn subsequences(mut parcel: &[u8]) -> Vec<(u32, u8)> {
        let mut found = Vec::new();
        while let Some((length, rest)) = parcel.split_first_chunk::<4>() {
            let (message, rest) = rest.split_at(u32::from_le_bytes(*length) as usize);
            let subsequence = u32::from_le_bytes(*message.first_chunk().unwrap());
            let tags = usize::from(u16::from_le_bytes([message[4], message[5]]));
            found.push((subsequence, message[6 + 3 * tags]));
            parcel = rest;
        }
        found
    }

    #[test]
    fn a_transaction_is_introduced_once_at_every_log_it_reaches() {
        let mut outgoing = Outgoing::through(Rc::new(TwoLogs));
        let set = || MutationRecord::set("a".into(), "b".into());
        outgoing.begin_transaction(&SPAN);
        outgoing.address([tag(0)]);
        outgoing.write_mutation(set());
        outgoing.address([tag(0), tag(1)]);
        outgoing.write_mutation(set());
        outgoing.begin_transaction(&SPAN);
        outgoing.address([tag(1)]);
        outgoing.write_mutation(set());
        outgoing.write_state(&["one".into(), "two".into()]);
        let parcels = outgoing.finish();
        assert_eq!(subsequences(&parcels[0]), [(1, 22), (2, 0), (4, 0)]);
        assert_eq!(
            subsequences(&parcels[1]),
            [(3, 22), (4, 0), (5, 22), (6, 0), (7, b'o'), (8, b't')]
        );
    }

    #[test]
    fn a_change_without_a_transaction_is_introduced_without_a_span() {
        let mut outgoing = Outgoing::through(Rc::new(TwoLogs));
        outgoing.address([tag(0)]);
        outgoing.write_mutation(MutationRecord::set("a".into(), "b".into()));
        let parcels = outgoing.finish();
        let introduction = [&[SPAN_MESSAGE][..], &[0; 25]].concat();
        assert_eq!(subsequences(&parcels[0]), [(1, 22), (2, 0)]);
        assert_eq!(parcels[0][13..39], introduction);
    }

    #[test]
    fn a_clear_of_one_key_is_abbreviated() {
        let clear = MutationRecord::clear(&KeyRange::single("k".into()));
        assert_eq!(encoded(clear)[..], *b"\x01\x02\0\0\0k\0\0\0\0\0");
    }
}
