use crustacean_encryption::json::Json;
use crustacean_exported::exported;
use crustacean_management::{
    automatic::{Extent, Plan},
    replication::Surveyor,
    survey::{Advice, advise},
};

use crate::{
    management::{OFFICE, RawAssignment},
    memory::{Collector, Items},
};

#[repr(C)]
pub struct RawSuggestion {
    cluster: Extent,
    before: Extent,
    after: Extent,
    resolvers: Plan,
    commit_proxies: Plan,
    grv_proxies: Plan,
    logs: Plan,
}

impl From<&Advice> for RawSuggestion {
    fn from(Advice { suggestion, .. }: &Advice) -> Self {
        Self {
            cluster: suggestion.cluster,
            before: suggestion.before,
            after: suggestion.after,
            resolvers: suggestion.resolvers,
            commit_proxies: suggestion.commit_proxies,
            grv_proxies: suggestion.grv_proxies,
            logs: suggestion.logs,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_suggest(
    status: Items<u8>,
    found: *mut RawSuggestion,
    replications: Collector<Items<u8>>,
    assignments: Collector<RawAssignment>,
) -> i32 {
    let status = Json::try_from(unsafe { status.as_slice() }).unwrap_or(Json::Null);
    let advice = advise(&OFFICE, &status, &OFFICE.usual());
    advice.iter().for_each(|advice| {
        unsafe { found.write(advice.into()) };
        let names = [&advice.replication, &advice.suggestion.replication];
        replications.extend(names.map(|name| Items::from(&name[..])));
        let classes = advice.tuning.classes.iter();
        assignments.extend(classes.map(|(address, class)| RawAssignment::new(*address, *class)));
    });
    i32::from(advice.is_some())
}
