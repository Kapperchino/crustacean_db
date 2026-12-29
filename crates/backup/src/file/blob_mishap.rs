use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};

const MISHAP: Site = Site {
    component: "FileBackupAgent",
    number: 13,
};
const RARITY: f64 = 0.01;
const LOOKUP_FAILED: ErrorCode = ErrorCode(1041);
const REQUEST_FAILED: ErrorCode = ErrorCode(1523);

pub fn strike(host: &impl Host) -> Result<(), Fault> {
    match host.misbehaves(MISHAP, Odds::Usual) && host.uniform() < RARITY {
        false => Ok(()),
        true => mishap(host.uniform()),
    }
}

fn mishap(chance: f64) -> Result<(), Fault> {
    let ladder = [
        (0.5, REQUEST_FAILED),
        (0.7, ErrorCode::CONNECTION_FAILED),
        (0.8, ErrorCode::TIMED_OUT),
        (0.9, LOOKUP_FAILED),
    ];
    ladder
        .into_iter()
        .find(|(limit, _)| chance < *limit)
        .map_or(Ok(()), |(_, code)| Err(Fault::genuine(code)))
}
