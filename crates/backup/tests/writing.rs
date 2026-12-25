use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    file::writing::{LogBlocks, RangeBlocks},
    services::LogFile,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, executor::block_on};

#[derive(Clone, Default)]
struct Sheet(Rc<RefCell<Vec<u8>>>);

impl LogFile for Sheet {
    fn name(&self) -> String {
        "sheet".into()
    }

    fn size(&self) -> i64 {
        self.0.borrow().len() as i64
    }

    fn append(&self, bytes: Bytes) -> Operation<()> {
        self.0.borrow_mut().extend_from_slice(&bytes);
        async { Ok(()) }.boxed_local()
    }

    fn finish(&self) -> Operation<()> {
        async { Ok(()) }.boxed_local()
    }
}

fn text(content: &'static str) -> Bytes {
    Bytes::from_static(content.as_bytes())
}

#[test]
fn log_blocks_are_padded_and_start_with_their_version() {
    let sheet = Sheet::default();
    let mut blocks = LogBlocks::new(sheet.clone(), 24);
    block_on(async {
        blocks.write_row(&text("ab"), &text("cde")).await?;
        blocks.write_row(&text("f"), &text("g")).await
    })
    .unwrap();
    let expected = [
        &2001_u32.to_le_bytes()[..],
        b"\0\0\0\x02ab\0\0\0\x03cde",
        &[0xff; 7],
        &2001_u32.to_le_bytes(),
        b"\0\0\0\x01f\0\0\0\x01g",
    ]
    .concat();
    assert_eq!(*sheet.0.borrow(), expected);
}

#[test]
fn later_range_blocks_repeat_the_last_row() {
    let sheet = Sheet::default();
    let mut blocks = RangeBlocks::new(sheet.clone(), 40);
    block_on(async {
        blocks.write_key(&text("a")).await?;
        blocks.write_row(&text("b"), &text("0123456789")).await?;
        blocks.write_key(&text("cdefghijk")).await
    })
    .unwrap_err();
    let sheet = sheet.0.borrow();
    let first = [
        &1001_u32.to_le_bytes()[..],
        b"\0\0\0\x01a\0\0\0\x01b\0\0\0\x0a0123456789",
        &[0xff; 12],
    ]
    .concat();
    let second = [
        &1001_u32.to_le_bytes()[..],
        b"\0\0\0\x01b\0\0\0\x01b\0\0\0\x0a0123456789",
    ]
    .concat();
    assert_eq!(sheet[..40], first);
    assert_eq!(sheet[40..], second);
}

#[test]
fn a_row_larger_than_a_block_is_refused() {
    let mut blocks = LogBlocks::new(Sheet::default(), 8);
    let written = block_on(blocks.write_row(&text("key"), &text("value")));
    assert_eq!(
        written.map_err(|fault: Fault| fault.code),
        Err(ErrorCode(2313))
    );
}
