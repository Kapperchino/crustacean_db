use std::ptr::NonNull;

use crustacean_backup::database::Row;
use crustacean_exported::exported;
use crustacean_grv_proxy::{
    client_settings::SettingsVersion,
    distributor::{Call, Distributor, DistributorDesk, Move, follow_distributor},
    settings_office::{SettingsDesk, Timing, serve_settings},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, RawDatabase},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, flagged},
};

#[repr(C)]
pub struct RawDistributorDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawSettingsDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawSetting {
    key: Items<u8>,
    value: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_grv_distributor_drop(desk: *mut RawDistributorDesk);
    fn crustacean_grv_distributor_is_present(desk: *mut RawDistributorDesk) -> i32;
    fn crustacean_grv_distributor_listen(
        desk: *mut RawDistributorDesk,
        call: Call,
    ) -> *mut RawOperation;
    fn crustacean_grv_distributor_report_news(desk: *mut RawDistributorDesk);
    fn crustacean_grv_distributor_report_failure(desk: *mut RawDistributorDesk, fault: Outcome);
    fn crustacean_grv_distributor_keep_size(desk: *mut RawDistributorDesk) -> Outcome;
    fn crustacean_grv_distributor_make(desk: *mut RawDistributorDesk, next: Move);

    fn crustacean_grv_settings_drop(desk: *mut RawSettingsDesk);
    fn crustacean_grv_settings_request(desk: *mut RawSettingsDesk) -> *mut RawOperation;
    fn crustacean_grv_settings_keep(desk: *mut RawSettingsDesk, settings: Items<RawSetting>);
    fn crustacean_grv_settings_serve(desk: *mut RawSettingsDesk, version: i64);
    fn crustacean_grv_settings_refuse(desk: *mut RawSettingsDesk, fault: Outcome);
}

struct FlowDistributorDesk(NonNull<RawDistributorDesk>);

impl Drop for FlowDistributorDesk {
    fn drop(&mut self) {
        unsafe { crustacean_grv_distributor_drop(self.0.as_ptr()) };
    }
}

impl DistributorDesk for FlowDistributorDesk {
    fn distributor(&self) -> Distributor {
        let is_present = unsafe { crustacean_grv_distributor_is_present(self.0.as_ptr()) };
        flagged(is_present, Distributor::Present, Distributor::Absent)
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_grv_distributor_listen(self.0.as_ptr(), call) })
    }

    fn report_news(&self) {
        unsafe { crustacean_grv_distributor_report_news(self.0.as_ptr()) };
    }

    fn report_failure(&self, fault: Fault) {
        let fault = Outcome::from(fault);
        unsafe { crustacean_grv_distributor_report_failure(self.0.as_ptr(), fault) };
    }

    fn keep_size(&self) -> Result<(), Fault> {
        unsafe { crustacean_grv_distributor_keep_size(self.0.as_ptr()) }.finished()
    }

    fn make(&self, next: Move) {
        unsafe { crustacean_grv_distributor_make(self.0.as_ptr(), next) };
    }
}

struct FlowSettingsDesk {
    host: FlowHost,
    database: FlowDatabase,
    timing: Timing,
    raw: NonNull<RawSettingsDesk>,
}

impl Drop for FlowSettingsDesk {
    fn drop(&mut self) {
        unsafe { crustacean_grv_settings_drop(self.raw.as_ptr()) };
    }
}

impl SettingsDesk for FlowSettingsDesk {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn database(&self) -> &FlowDatabase {
        &self.database
    }

    fn timing(&self) -> Timing {
        self.timing
    }

    fn request(&self) -> Operation<SettingsVersion> {
        started(unsafe { crustacean_grv_settings_request(self.raw.as_ptr()) })
            .map_ok(|version| SettingsVersion(version as i64))
            .boxed_local()
    }

    fn keep(&self, settings: &[Row]) {
        let settings: Vec<RawSetting> = settings
            .iter()
            .map(|Row { key, value }| RawSetting {
                key: key.as_ref().into(),
                value: value.as_ref().into(),
            })
            .collect();
        let settings = Items::from(settings.as_slice());
        unsafe { crustacean_grv_settings_keep(self.raw.as_ptr(), settings) };
    }

    fn serve(&self, SettingsVersion(version): SettingsVersion) {
        unsafe { crustacean_grv_settings_serve(self.raw.as_ptr(), version) };
    }

    fn refuse(&self, fault: Fault) {
        unsafe { crustacean_grv_settings_refuse(self.raw.as_ptr(), Outcome::from(fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_distributor_follow(
    desk: NonNull<RawDistributorDesk>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(follow_distributor(FlowDistributorDesk(desk)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_settings_hold(
    desk: NonNull<RawSettingsDesk>,
    database: NonNull<RawDatabase>,
    timing: Timing,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(serve_settings(FlowSettingsDesk {
        host: FlowHost { id: [0, 0] },
        database: unsafe { FlowDatabase::retained(database) },
        timing,
        raw: desk,
    }))
}
