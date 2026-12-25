mod support;

use crustacean_redwood_pager::{
    envelope::{self, Envelope, Kind},
    faults,
    ids::{PageId, Version},
    page::{Dimensions, Page},
};
use crustacean_runtime::fault::Fault;
use support::{TestPage, World};

const PAGE_SIZE: usize = 8 * 1024;
const PAGE: Dimensions = Dimensions {
    logical: PAGE_SIZE,
    physical: PAGE_SIZE,
};
const ENCODING_AT: usize = 1;
const PAYLOAD_AT: usize = 3;
const PLAIN: u8 = 0;
const XOR: u8 = 1;
const XOR_PAYLOAD: u8 = 53;

struct Written {
    page: TestPage,
    id: PageId,
    contents: Vec<u8>,
}

fn write_random(world: &World, encoding: u8) -> Written {
    let page = TestPage::new(PAGE);
    page.write(|bytes| {
        envelope::prepare(bytes, Kind::StandaloneQueue, 1);
        bytes[ENCODING_AT] = encoding;
        if encoding == XOR {
            bytes[PAYLOAD_AT] = XOR_PAYLOAD;
        }
        let payload = envelope::payload_range(bytes);
        bytes[payload].fill_with(|| world.next() as u8);
    });
    let id = PageId(world.next() as u32);
    let contents = payload(&page);
    page.write(|bytes| envelope::stamp(bytes, id, Version(1), 0.0));
    envelope::seal(&page, id).unwrap();
    Written { page, id, contents }
}

fn payload(page: &TestPage) -> Vec<u8> {
    page.read(|bytes| bytes[envelope::payload_range(bytes)].to_vec())
}

fn open(page: &TestPage, id: PageId) -> Result<(), Fault> {
    page.read(|bytes| Envelope::of(bytes)?.verify_header(id))?;
    envelope::open_payload(page, id)
}

#[test]
fn a_sealed_page_opens_to_what_was_written() {
    let world = World::new(11);
    [PLAIN, XOR].into_iter().for_each(|encoding| {
        let Written { page, id, contents } = write_random(&world, encoding);
        assert_eq!(payload(&page) == contents, encoding == PLAIN);
        assert_eq!(open(&page, id), Ok(()));
        assert_eq!(payload(&page), contents);
    });
}

#[test]
fn page_content_checksum() {
    let world = World::new(12);
    [PLAIN, XOR]
        .into_iter()
        .cycle()
        .take(200)
        .for_each(|encoding| {
            let Written { page, id, .. } = write_random(&world, encoding);
            page.write(|bytes| {
                let payload = envelope::payload_range(bytes);
                let at = payload.start + world.below(payload.len() as u64) as usize;
                bytes[at] = !bytes[at];
            });
            assert_eq!(open(&page, id), Err(faults::DAMAGED_PAYLOAD));
        });
}

#[test]
fn a_misplaced_or_damaged_header_is_refused() {
    let world = World::new(13);
    let Written { page, id, .. } = write_random(&world, PLAIN);
    assert_eq!(open(&page, id.plus(1)), Err(faults::WRONG_PAGE));
    page.write(|bytes| bytes[20] ^= 1);
    assert_eq!(open(&page, id), Err(faults::DAMAGED_HEADER));
    page.write(|bytes| bytes[0] = 9);
    assert_eq!(open(&page, id), Err(faults::UNSUPPORTED_HEADER));
}
