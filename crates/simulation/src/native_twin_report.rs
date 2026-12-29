use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::{
    selector::Selector,
    twin_report::{Row, Spelling, Verdict, compare, described, first_difference, shown},
};

use crate::memory::{Collector, Items, flagged};

#[repr(C)]
pub struct RawSelector {
    key: Items<u8>,
    past_key: i32,
    offset: i32,
}

impl RawSelector {
    unsafe fn selector(&self) -> Selector {
        let key: Bytes = unsafe { self.key.to_bytes() };
        Selector {
            key,
            past_key: flagged(self.past_key, true, false),
            offset: self.offset,
        }
    }
}

#[repr(C)]
pub struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

#[repr(C)]
pub struct RawDetail {
    name: Items<u8>,
    text: Items<u8>,
    spelling: Spelling,
}

fn rows<'a>(rows: &'a Items<RawRow>) -> Vec<Row<'a>> {
    unsafe { rows.as_slice() }
        .iter()
        .map(|row| Row {
            key: unsafe { row.key.as_slice() },
            value: unsafe { row.value.as_slice() },
        })
        .collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_twin_compare_selectors(
    storage: RawSelector,
    test: RawSelector,
) -> Verdict {
    compare(&unsafe { storage.selector() }, &unsafe { test.selector() })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_twin_describe_selector(
    selector: RawSelector,
    text: Collector<Items<u8>>,
) {
    let described = described(&unsafe { selector.selector() });
    text.extend([Items::from(described.as_bytes())]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_twin_show_value(
    value: Items<u8>,
    text: Collector<Items<u8>>,
) {
    let shown = shown(unsafe { value.as_slice() });
    text.extend([Items::from(&shown[..])]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_twin_first_difference(
    storage: Items<RawRow>,
    test: Items<RawRow>,
    collector: Collector<RawDetail>,
) {
    let details = first_difference(&rows(&storage), &rows(&test));
    for detail in details.expect("the replies of the twins differ") {
        collector.extend([RawDetail {
            name: Items::from(detail.name.as_bytes()),
            text: Items::from(&detail.text[..]),
            spelling: detail.spelling,
        }]);
    }
}
