use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_grv_proxy::{
    client_settings::{LegacySettings, Migration, SettingsVersion},
    distributor::{Distributor, Event, Move},
    tenure::{Ending, Listing, Standing},
};

use crate::memory::{Collector, Items, flagged};

fn raw_move(next: Move) -> i32 {
    match next {
        Move::Idle => 0,
        Move::AskAtOnce => 1,
        Move::Ask => 2,
        Move::AskLater => 3,
        Move::Fail => 4,
    }
}

fn distributor(present: i32) -> Distributor {
    flagged(present, Distributor::Present, Distributor::Absent)
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_distributor_changed(present: i32) -> i32 {
    raw_move(Move::after(Event::Changed(distributor(present))))
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_distributor_due(present: i32) -> i32 {
    raw_move(Move::after(Event::Due(distributor(present))))
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_distributor_measured() -> i32 {
    raw_move(Move::after(Event::Measured))
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_distributor_failed(code: i32) -> i32 {
    raw_move(Move::after(Event::Failed(ErrorCode(code))))
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_is_removed(
    recruited: u64,
    published: u64,
    listed: i32,
) -> i32 {
    let listing = flagged(listed, Listing::Listed, Listing::Missing);
    i32::from(Standing::of(recruited, published, listing) == Standing::Removed)
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_ends_quietly(code: i32) -> i32 {
    i32::from(Ending::from(ErrorCode(code)) == Ending::Expected)
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_settings_refreshed(held: i64, stored: &[u8; 8]) -> i64 {
    SettingsVersion(held).refreshed(Some(*stored)).0
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_settings_serve(held: i64, known: i64) -> i32 {
    SettingsVersion(held)
        .serve(SettingsVersion(known))
        .map_or_else(|code| code.0, |_| ErrorCode::SUCCESS.0)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_settings_migrate(
    sample_rate: Option<&f64>,
    size_limit: Option<&i64>,
    rate: Collector<Items<u8>>,
    size: Collector<Items<u8>>,
) {
    let migration = Migration::from(LegacySettings {
        sample_rate: sample_rate.copied(),
        size_limit: size_limit.copied(),
    });
    rate.extend(
        migration
            .sample_rate
            .iter()
            .map(|value| Items::from(value.as_ref())),
    );
    size.extend(
        migration
            .size_limit
            .iter()
            .map(|value| Items::from(value.as_ref())),
    );
}
