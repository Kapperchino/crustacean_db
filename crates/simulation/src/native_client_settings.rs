use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_native_client::client_settings::{
    Aspect, Cluster, Complaint, Setting, TraceLog, TraceStep, notices,
};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    flow::Outcome,
    host::FlowHost,
    memory::{Items, flagged},
    native_wishes::RawParameter,
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[repr(C)]
pub struct RawSetting {
    aspect: Aspect,
    number: i64,
    text: Items<u8>,
    value: Items<u8>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_client_setting_asked(
    option: i32,
    parameter: RawParameter,
    longest_identifier: usize,
    setting: &mut RawSetting,
) -> Outcome {
    let parameter = unsafe { parameter.parameter() };
    let asked = Setting::asked(option, parameter, longest_identifier);
    for notice in notices(option, parameter, &asked) {
        HOST.report(notice);
    }
    if let Err(Complaint::Spoken(message)) = &asked {
        eprintln!("{message}");
    }
    asked
        .map(|asked| {
            *setting = RawSetting {
                aspect: asked.aspect,
                number: asked.number,
                text: asked.text.into(),
                value: asked.value.into(),
            };
        })
        .map_err(|complaint| Fault::genuine(ErrorCode::from(complaint)))
        .into()
}

#[exported]
pub extern "C-unwind" fn crustacean_client_trace_step(
    is_wanted: i32,
    is_open: i32,
    has_address: i32,
    has_cluster: i32,
) -> TraceStep {
    let log = match (is_wanted, is_open, has_address) {
        (0, _, _) => TraceLog::Unwanted,
        (_, 0, _) => TraceLog::Closed,
        (_, _, 0) => TraceLog::WithoutAddress,
        _ => TraceLog::Complete,
    };
    TraceStep::next(log, flagged(has_cluster, Cluster::Known, Cluster::Unknown))
}
