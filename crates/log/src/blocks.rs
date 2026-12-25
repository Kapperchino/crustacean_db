use std::collections::VecDeque;

use bytes::Bytes;
use crustacean_core::version::Version;

use crate::packet::Packet;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BlockRules {
    pub capacity: usize,
    pub overhead_factor: f64,
}

impl BlockRules {
    fn charge(&self, size: usize, onto: i64) -> i64 {
        (size as f64).mul_add(self.overhead_factor, onto as f64) as i64
    }

    fn refund(&self, size: usize) -> i64 {
        (size as f64 * self.overhead_factor) as i64
    }
}

struct Block {
    version: Version,
    size: usize,
    packet: Bytes,
}

pub struct Blocks {
    rules: BlockRules,
    blocks: VecDeque<Block>,
    room: usize,
}

impl Blocks {
    pub fn new(rules: BlockRules) -> Self {
        Self {
            rules,
            blocks: VecDeque::new(),
            room: 0,
        }
    }

    pub fn push(&mut self, version: Version, packet: &Packet) -> i64 {
        let total = packet.bytes().len();
        let mut room = match self.blocks.is_empty() {
            true => self.fresh(total),
            false => self.room,
        };
        let mut size = 0;
        let mut charged = 0;
        for message in packet.messages() {
            let length = message.frame.len();
            if length > room - size {
                charged = self.close(version, size, packet, charged);
                room = self.fresh(total - message.start);
                size = 0;
            }
            size += length;
        }
        self.room = room - size;
        self.close(version, size, packet, charged)
    }

    pub fn pop(&mut self, limit: Version) -> Option<i64> {
        self.blocks
            .pop_front_if(|block| block.version <= limit)
            .map(|block| self.rules.refund(block.size))
    }

    pub fn packet(&self, version: Version) -> Option<&Bytes> {
        let index = self.blocks.partition_point(|block| block.version < version);
        self.blocks
            .get(index)
            .filter(|block| block.version == version)
            .map(|block| &block.packet)
    }

    fn fresh(&self, wanted: usize) -> usize {
        self.rules.capacity.max(wanted)
    }

    fn close(&mut self, version: Version, size: usize, packet: &Packet, charged: i64) -> i64 {
        self.blocks.push_back(Block {
            version,
            size,
            packet: packet.bytes().clone(),
        });
        self.rules.charge(size, charged)
    }
}
