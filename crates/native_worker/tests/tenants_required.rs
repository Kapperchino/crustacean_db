#[allow(dead_code)]
mod town;

use town::{Program, Town, eventually};

const MODE: &str = "single storage_engine=ssd-redwood-1 log_engine=ssd-redwood-1 \
                    tenant_mode=required_experimental";

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn native_roles_serve_a_database_that_requires_tenants() {
    let mut town = Town::gathering("stateless", &[]);
    let first = town.join(Program::Native, "storage");
    let log = town.join(Program::Native, "log");
    town.create(MODE);
    town.console("tenant create orchard");
    town.console("usetenant orchard; writemode on; set apple red");
    let found = town.console("usetenant orchard; get apple");
    assert!(found.contains("`apple' is `red'"), "{found}");
    let refused = town.console("get apple");
    assert!(refused.contains("tenant name required"), "{refused}");
    let second = town.join(Program::Native, "storage");
    let expected = [
        (first, "StorageServer"),
        (log, "SharedTLog"),
        (second, "StorageServer"),
    ];
    expected.into_iter().for_each(|(member, role)| {
        eventually(60, role, || {
            let events = town.events_of(member, "Role");
            let mut roles = events.iter().filter_map(|event| event.get("As"));
            roles.any(|name| name == role).then_some(())
        });
    });
}
