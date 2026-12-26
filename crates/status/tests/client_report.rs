use std::{
    cell::{Cell, RefCell},
    ops::Range,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_status::client_report::{
    Coordinator, Currency, DataHealth, Health, Reachability, StatusDesk, Survey, Tolerance,
    fetch_status,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

struct Office {
    survey: Result<Survey, Fault>,
    currency: Currency,
    leader: Option<&'static str>,
    reply: Result<(), ErrorCode>,
    health: Health,
    tolerance: RefCell<Tolerance>,
    kept: Cell<usize>,
}

impl Default for Office {
    fn default() -> Self {
        let coordinator = |address: &str, protocol| Coordinator {
            address: address.into(),
            reachability: match protocol {
                Some(_) => Reachability::Reachable,
                None => Reachability::Unreachable,
            },
            protocol,
        };
        Self {
            survey: Ok(Survey {
                quorum: Reachability::Reachable,
                coordinators: vec![
                    coordinator("1.1.1.1:1", Some(0xfdb)),
                    coordinator("1.1.1.2:1", Some(0xfdb)),
                    coordinator("1.1.1.3:1", None),
                ],
            }),
            currency: Currency::Current,
            leader: Some("1.1.1.9:1"),
            reply: Ok(()),
            health: Health {
                recovery: Some(Bytes::from("fully_recovered")),
                database: Some(true),
                process_messages: Some(0),
                data: Some(DataHealth::Healthy),
                messages: Some(0),
            },
            tolerance: RefCell::new(Tolerance {
                data: 2,
                availability: 1,
            }),
            kept: Cell::new(0),
        }
    }
}

impl StatusDesk for Office {
    type Host = Machine;
    type Document = (String, Tolerance, usize);

    fn host(&self) -> &Machine {
        &Machine
    }
    fn survey(&self) -> Operation<()> {
        ready(self.survey.as_ref().map(|_| ()).map_err(|fault| *fault)).boxed_local()
    }
    fn surveyed(&self) -> Result<Survey, Fault> {
        self.survey.clone()
    }
    fn location(&self) -> String {
        "fdb.cluster".into()
    }
    fn check_file(&self) -> Operation<Currency> {
        ready(Ok(self.currency)).boxed_local()
    }
    fn stored_connection(&self) -> Operation<String> {
        ready(Ok("a:b@1".into())).boxed_local()
    }
    fn connection(&self) -> String {
        "a:b@2".into()
    }
    fn leader(&self) -> Option<String> {
        self.leader.map(String::from)
    }
    fn leader_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn ask_leader(&self) {}
    fn replied(&self) -> Operation<Result<(), ErrorCode>> {
        ready(Ok(self.reply)).boxed_local()
    }
    fn tolerance(&self) -> Result<Option<Tolerance>, Fault> {
        Ok(Some(self.tolerance.borrow().clone()))
    }
    fn set_tolerance(&self, tolerance: Tolerance) {
        self.tolerance.replace(tolerance);
    }
    fn health(&self) -> Health {
        self.health.clone()
    }
    fn keep_cluster(&self) {
        self.kept.set(self.kept.get() + 1);
    }
    fn finish(&self, client: &[u8]) -> Self::Document {
        let client = String::from_utf8(client.to_vec()).unwrap();
        (client, self.tolerance.borrow().clone(), self.kept.get())
    }
}

fn fetched(office: Office) -> (String, Tolerance, usize) {
    fetch_status(office).now_or_never().unwrap().unwrap()
}

#[test]
fn a_reachable_cluster_is_healthy_and_tolerates_what_its_coordinators_do() {
    let (client, tolerance, kept) = fetched(Office::default());
    assert!(client.contains(r#""database_status":{"healthy":true,"available":true}"#));
    assert!(
        client.contains(r#""address":"1.1.1.1:1","reachable":true,"protocol":"0000000000000fdb""#)
    );
    assert!(client.contains(r#""address":"1.1.1.3:1","reachable":false}"#));
    assert!(client.contains(r#""messages":[]"#));
    let least = Tolerance {
        data: 0,
        availability: 0,
    };
    assert_eq!((tolerance, kept), (least, 1));
}

#[test]
fn an_outdated_cluster_file_is_explained_with_escaped_lines() {
    let (client, ..) = fetched(Office {
        currency: Currency::Outdated,
        ..Office::default()
    });
    assert!(
        client.contains(r"connection string.\u000aThe file contains the connection string: a:b@1")
    );
    assert!(client.contains(r#"{"healthy":false,"available":true}"#));
}

#[test]
fn failures_are_told_as_messages() {
    let silent = Office {
        reply: Err(ErrorCode::SERVER_OVERLOADED),
        ..Office::default()
    };
    assert!(fetched(silent).0.contains("server_overloaded"));
    let lost = Office {
        survey: Err(Fault::genuine(ErrorCode::IO_ERROR)),
        ..Office::default()
    };
    let (client, _, kept) = fetched(lost);
    assert!(client.contains("status_incomplete_coordinators"));
    assert!(client.contains(r#"{"healthy":false,"available":false}"#));
    assert_eq!(kept, 0);
    let headless = Office {
        leader: None,
        ..Office::default()
    };
    assert!(fetched(headless).0.contains("no_cluster_controller"));
}
