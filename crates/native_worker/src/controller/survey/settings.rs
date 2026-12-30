use crustacean_inspection::blueprint::{Distribution, Exempt, Posture, Replication};
use crustacean_management::{
    database_configuration::{Names, PolicyDetail},
    maintenance::Maintenance,
};
use crustacean_native_database::blueprint::Plan;
use crustacean_status::json::{Array, Object};

use super::clerk::planted;
use crate::controller::{
    banishment::Banishment,
    translation::{store_name, store_type},
};

const PREFIX: &[u8] = b"\xff/conf/";
const WIGGLE_LOCALITY: &[u8] = b"\xff/conf/perpetual_storage_wiggle_locality";
const ANYWHERE: &[u8] = b"0";

fn migration(code: i32) -> &'static str {
    match code {
        1 => "disabled",
        2 => "aggressive",
        3 => "gradual",
        _ => "unset",
    }
}

fn tenant_mode(code: i32) -> &'static str {
    match code {
        1 => "optional_experimental",
        2 => "required_experimental",
        _ => "disabled",
    }
}

fn encryption_mode(code: i32) -> &'static str {
    match code {
        1 => "domain_aware",
        2 => "cluster_aware",
        _ => "disabled",
    }
}

fn engine(code: i32) -> &'static [u8] {
    store_name(store_type(code).kind).as_bytes()
}

pub fn describe_plan(plan: &Plan, banned: &Banishment, coordinators: usize) -> Object {
    let numbers = &plan.configuration().numbers;
    let wiggle_locality = plan.rows().get(WIGGLE_LOCALITY);
    let names = Names {
        log_engine: engine(numbers.log_engine),
        storage_engine: engine(numbers.storage_engine),
        test_engine: engine(numbers.test_engine),
        wiggle_engine: engine(numbers.wiggle_engine),
        wiggle_locality: wiggle_locality.map_or(ANYWHERE, |locality| locality),
        migration: migration(numbers.migration).as_bytes(),
        tenant_mode: tenant_mode(numbers.tenant_mode).as_bytes(),
        encryption_mode: encryption_mode(numbers.encryption_mode).as_bytes(),
    };
    let is_overridden = |name: &str| {
        let key = [PREFIX, name.as_bytes()].concat();
        plan.rows().contains_key(&key[..])
    };
    let document =
        plan.configuration()
            .document(&names, plan.usual(), PolicyDetail::Shown, is_overridden);
    let servers = banned.servers.iter();
    let servers = servers.map(|server| Object::default().with("address", server.to_string()));
    let localities = banned.localities.iter();
    let localities = localities.map(|locality| Object::default().with("locality", locality));
    Object::from(&planted(document))
        .with(
            "excluded_servers",
            servers.chain(localities).collect::<Array>(),
        )
        .with("coordinators_count", coordinators as i32)
}

fn describe_exemption(exempt: &Exempt) -> Object {
    match Maintenance::covers_every_failure_of(&exempt.zone) {
        true => Object::default().with("data_distribution_disabled_for_ss_failures", true),
        false => Object::default()
            .with("maintenance_zone", &exempt.zone)
            .with("maintenance_seconds_remaining", exempt.seconds),
    }
}

fn hexadecimal(bytes: &[u8]) -> String {
    let bytes = bytes.iter().map(|byte| match byte.is_ascii_alphanumeric() {
        true => format!("{byte:02x} ({})", char::from(*byte)),
        false => format!("{byte:02x}"),
    });
    bytes.collect::<Vec<String>>().join(" ")
}

pub fn describe_posture(posture: &Posture) -> Object {
    let mut document =
        Object::default().with("full_replication", posture.replication == Replication::Full);
    let exemption = posture.exempt.iter().map(describe_exemption);
    exemption.for_each(|exemption| document.absorb(&exemption));
    let unbalanced = posture.unbalanced.as_ref();
    let stopped = (posture.distribution == Distribution::Stopped).then_some(true);
    document
        .with_some(
            "data_distribution_disabled_for_rebalance",
            unbalanced.map(|_| true),
        )
        .with_some(
            "data_distribution_disabled_hex",
            unbalanced.map(|ignored| hexadecimal(ignored)),
        )
        .with_some("data_distribution_disabled", stopped)
}
