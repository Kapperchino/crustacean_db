use std::panic::catch_unwind;

use bytes::{Bytes, BytesMut};
use crustacean_core::error::ErrorCode;
use crustacean_wire::{
    interface::{common::PingRequest, coordination::*, proxy::*, storage::*},
    packet::{Packet, PacketDecoder, decode, packet},
    reply::ReplyPromise,
    uid::Uid,
};
use tokio_util::codec::Decoder;

fn attempt(bytes: &[u8]) {
    let bytes = Bytes::copy_from_slice(bytes);
    let _ = decode::<OpenDatabaseRequest>(bytes.clone());
    let _ = decode::<CommitTransactionRequest>(bytes.clone());
    let _ = decode::<GetKeyValuesRequest>(bytes.clone());
    let _ = decode::<KeyLocationsRequest>(bytes.clone());
    let _ = decode::<Result<ClientDbInfo, ErrorCode>>(bytes.clone());
    let _ = decode::<Result<KeyLocationsReply, ErrorCode>>(bytes.clone());
    let _ = decode::<Result<GetKeyValuesReply, ErrorCode>>(bytes.clone());
    let _ = decode::<Result<GetMappedKeyValuesReply, ErrorCode>>(bytes);
}

fn recorded() -> impl Iterator<Item = Vec<u8>> {
    include_str!("golden.txt")
        .lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(_, hex)| {
            (0..hex.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
                .collect()
        })
}

#[test]
fn damaged_messages_are_rejected_without_panicking() {
    recorded().for_each(|message| {
        (0..message.len()).for_each(|at| {
            let damaged = [0, 1, 0x7f, 0x80, 0xff]
                .map(|byte| [&message[..at], &[byte], &message[at + 1..]].concat());
            let survived = catch_unwind(|| {
                attempt(&message[..at]);
                damaged.iter().for_each(|message| attempt(message));
            });
            assert!(survived.is_ok(), "byte {at} of {message:02x?}");
        });
    });
}

fn ping() -> Bytes {
    let reply = ReplyPromise::to(Uid::random());
    packet(Uid::well_known(1), &PingRequest { reply })
}

fn receive(bytes: &[u8]) -> anyhow::Result<Option<Packet>> {
    PacketDecoder.decode(&mut BytesMut::from(bytes))
}

#[test]
fn packets_arrive_whole() {
    let sent = ping();
    (0..sent.len()).for_each(|len| assert!(receive(&sent[..len]).unwrap().is_none(), "{len}"));
    let received = receive(&sent).unwrap().unwrap();
    assert_eq!(received.token, Uid::well_known(1));
    received.decode::<PingRequest>().unwrap();
}

#[test]
fn corrupted_packets_are_rejected() {
    let sent = ping();
    (4..sent.len()).for_each(|at| {
        let corrupted = [&sent[..at], &[!sent[at]], &sent[at + 1..]].concat();
        assert!(receive(&corrupted).is_err(), "{at}");
    });
}

#[test]
fn oversized_packets_are_rejected_before_they_arrive() {
    assert!(receive(&[0xff; 12]).is_err());
    assert!(receive(&[0; 12]).is_err());
}
