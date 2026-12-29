use std::{env, process, rc::Rc, thread, time::Duration};

use crustacean_core::address::Contact;
use crustacean_event_log::log::{EventLog, Settings};
use crustacean_launch::{
    settings::{Step, Topic},
    stop::Stop,
};
use crustacean_native_files::disk::Disk;
use crustacean_native_network::{rules::USUAL, station::Native};
use crustacean_native_vitals::guard::{Conclusion, MemoryLimit, OUT_OF_MEMORY};
use crustacean_native_worker::{
    folder::DataFolder, household::Reboot, order::Order, worker::Worker,
};
use crustacean_reactor::{
    chance::seed_from_system,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{event::Severity, fault::Fault};
use crustacean_transport::station::Role;

const USAGE: &str = "crustacean-worker -p <address> -C <cluster file> -d <data folder> \
                     -L <log folder> -c <class> \
                     [--elsewhere <classes of other processes>] [--locality-<key> <value>]\n\
                     Transaction logs are on trial: class log needs --unproven-log redwood and a \
                     cluster with log_engine=ssd-redwood-1. Encrypted Redwood files are refused.\n\
                     Storage is on trial too: class storage needs --unproven-storage redwood and a \
                     database made or changed with `configure ssd-redwood-1'; the default engine of \
                     a new database is refused.";
const FAILURE: i32 = 1;

fn remark(steps: &[Step]) {
    steps.iter().for_each(|step| match step.topic {
        Topic::Complain => eprint!("{}", step.value),
        _ => print!("{}", step.value),
    });
}

fn work(order: Order) -> std::io::Result<Result<Conclusion<Reboot>, Fault>> {
    remark(&order.remarks);
    let folder = DataFolder::prepared(order.data_folder.clone())?;
    let log = Rc::new(EventLog::open(Settings {
        directory: order.log_folder.clone(),
        base: "trace".to_owned(),
        address: Some(order.address),
        identifier: None,
        group: order.log_group.clone(),
        format: order.format,
        least_severity: Severity::Info,
        roll_bytes: order.log_size as usize,
        most_bytes: order.log_total,
        partial_suffix: String::new(),
    })?);
    let memory = MemoryLimit(order.memory);
    let reactor = Reactor::new(Pace::default(), log.clone())?;
    let own = Contact {
        primary: order.address,
        secondary: None,
    };
    let worker = Worker {
        network: Native::open(
            reactor.clone(),
            Role::Server,
            own,
            USUAL,
            order.security.clone(),
        ),
        disk: Disk::new(reactor.clone())?,
        log: log.clone(),
        folder,
        order,
    };
    let ended = reactor.block_on(memory.guard(reactor.clone(), worker.run()));
    log.close();
    ended
}

fn announced(order: Order) -> Order {
    let trials = [order.company.logs.notice(), order.company.storage.notice()];
    trials
        .into_iter()
        .flatten()
        .for_each(|notice| eprint!("{notice}"));
    order
}

fn main() {
    seed_from_system().expect("the system has random numbers");
    let status = match Order::read(env::args().collect()) {
        Ok(order) => match work(announced(order)) {
            Ok(Ok(Conclusion::OutOfMemory)) => OUT_OF_MEMORY,
            Ok(Ok(Conclusion::Finished(Reboot { seconds }))) => {
                thread::sleep(Duration::from_secs(seconds.into()));
                0
            }
            Ok(Err(fault)) => {
                eprintln!("the worker stopped: {}", fault.code.description());
                FAILURE
            }
            Err(error) => {
                eprintln!("the worker cannot run: {error}");
                FAILURE
            }
        },
        Err(Stop::Refused { complaint, .. }) => {
            eprint!("{complaint}");
            FAILURE
        }
        Err(_) => {
            println!("{USAGE}");
            FAILURE
        }
    };
    process::exit(status);
}
