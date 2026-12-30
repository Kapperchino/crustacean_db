use std::{env, process, rc::Rc, thread, time::Duration};

use crustacean_launch::{
    settings::{Step, Topic},
    stop::{Hint, Stop},
};
use crustacean_native_files::disk::Disk;
use crustacean_native_network::station::Native;
use crustacean_native_vitals::{
    guard::{Conclusion, MemoryLimit, OUT_OF_MEMORY, Watch},
    testimony::testify,
};
use crustacean_native_worker::{
    folder::DataFolder,
    household::Reboot,
    order::{Checking, Errand, Order, Renaming},
    suitability::log_notice,
    worker::Worker,
};
use crustacean_reactor::{
    chance::seed_from_system,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    assertion::{Surroundings, install},
    fault::Fault,
};
use crustacean_transport::station::Role;

const USAGE: &str = "crustacean-worker -p <address> -C <cluster file> -d <data folder> \
                     -L <log folder> -c <class> \
                     [--elsewhere <classes of other processes>] [--locality-<key> <value>]\n\
                     Classes log and transaction need a cluster with log_engine=ssd-redwood-1. \
                     Encrypted Redwood files are refused.\n\
                     Storage is on trial: class storage needs --unproven-storage redwood and a \
                     database made or changed with `configure ssd-redwood-1'; the default engine of \
                     a new database is refused.\n\
                     Data distribution is on trial: class data_distributor needs \
                     --unproven-distributor move.";
const FAILURE: i32 = 1;

fn remark(steps: &[Step]) {
    steps.iter().for_each(|step| match step.topic {
        Topic::Complain => eprint!("{}", step.value),
        _ => print!("{}", step.value),
    });
}

fn work(order: Order) -> std::io::Result<Result<Conclusion<Reboot>, Fault>> {
    remark(&order.remarks);
    let folder = DataFolder::prepared(order.data_folder.clone(), order.mount)?;
    let log = Rc::new(order.trace.open(Some(order.seats.primary.public))?);
    let watch = Watch {
        memory: MemoryLimit(order.memory),
        parent: order.parent,
    };
    let reactor = Reactor::new(Pace::default(), log.clone())?;
    testify(reactor.clone());
    let network = Native::open(
        reactor.clone(),
        Role::Server,
        order.seats.contact(),
        &order.tuned.knobs,
        order.security.clone(),
    );
    network.station().restrict(order.access.clone());
    let worker = Worker {
        network,
        disk: Disk::new(reactor.clone())?.on(order.mount),
        log: log.clone(),
        folder,
        order,
    };
    let ended = reactor.block_on(watch.guard(reactor.clone(), worker.run()));
    log.close();
    ended
}

fn rename(Renaming { change, trace }: Renaming) -> std::io::Result<Result<(), Fault>> {
    let log = Rc::new(trace.open(None)?);
    let reactor = Reactor::new(Pace::default(), log.clone())?;
    let disk = Disk::new(reactor.clone())?;
    let renamed = reactor.block_on(change.perform(disk));
    log.close();
    renamed
}

fn check(Checking { watch, trace }: Checking) -> std::io::Result<Result<(), Fault>> {
    let log = Rc::new(trace.open(Some(watch.place))?);
    let reactor = Reactor::new(Pace::default(), log.clone())?;
    testify(reactor.clone());
    let checked = reactor.block_on(watch.keep(reactor.clone()));
    log.close();
    checked
}

fn finished(outcome: std::io::Result<Result<(), Fault>>) -> i32 {
    let complaint = match outcome {
        Ok(Ok(())) => None,
        Ok(Err(fault)) => Some(fault.code.description().to_owned()),
        Err(error) => Some(error.to_string()),
    };
    complaint.map_or(0, |complaint| {
        eprintln!("Fatal Error: {complaint}");
        FAILURE
    })
}

fn announced(order: Order) -> Order {
    let notices = [
        log_notice(order.class),
        order.company.storage.notice(),
        order.company.distributor.notice(),
        order.company.controller.notice(),
    ];
    notices
        .into_iter()
        .flatten()
        .for_each(|notice| eprint!("{notice}"));
    order
}

fn report_violations() {
    install(Surroundings {
        catcher: |work| {
            work();
            Ok(())
        },
        witness: |rule, place| eprintln!("ERROR: a rule was violated at {place}: {rule}"),
    });
}

fn main() {
    report_violations();
    seed_from_system().expect("the system has random numbers");
    let status = match Errand::read(env::args().collect()) {
        Ok(Errand::Rename(renaming)) => finished(rename(renaming)),
        Ok(Errand::Check(checking)) => finished(check(checking)),
        Ok(Errand::Serve(order)) => match work(announced(*order)) {
            Ok(Ok(Conclusion::OutOfMemory)) => OUT_OF_MEMORY,
            Ok(Ok(Conclusion::Orphaned)) => 0,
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
        Err(Stop::Refused { complaint, hint }) => {
            eprint!("{complaint}");
            if hint == Hint::Given {
                let program = env::args().next().unwrap_or_default();
                eprintln!("Try `{program} --help' for more information.");
            }
            FAILURE
        }
        Err(_) => {
            println!("{USAGE}");
            FAILURE
        }
    };
    process::exit(status);
}
