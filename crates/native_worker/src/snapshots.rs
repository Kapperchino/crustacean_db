use std::{
    process::{Command, Output, Stdio},
    rc::Rc,
    sync::mpsc::{Receiver, TryRecvError, channel},
    thread,
};

use bytes::Bytes;
use crustacean_native_network::{
    service::{Asked, Caller as Answering},
    station::Native,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::interface::{common::Void, worker::WorkerSnapshotRequest};
use crustacean_worker::snapshots::{Caller, Copier, Folders, Reception, Snapshot, Snapshots};
use futures::FutureExt;

use crate::{household::Household, worker::VERSION};

const LONGEST_COPY: f64 = 300.0;
const LEAST_GAP: f64 = 5.0;
const BETWEEN_LOOKS: f64 = 0.1;
const MOST_OUTPUT: usize = 1024;
const FAILED: i64 = -1;

pub struct NativeCaller(Answering<Void>);

impl Caller for NativeCaller {
    fn reply(self, outcome: Result<(), Fault>) {
        let answer = outcome.map(|()| Void {}).map_err(|fault| fault.code);
        self.0.answer(answer);
    }
}

pub struct NativeCopier(Rc<Household>);

struct Task {
    program: String,
    arguments: Vec<String>,
}

impl Task {
    fn of(snapshot: &Snapshot, payload: &str, folder: &str) -> Self {
        let mut words = payload.split(' ').map(str::to_owned);
        let program = words.next().unwrap_or_default();
        let id = snapshot.id.to_string();
        let told = [
            "--path",
            folder,
            "--version",
            VERSION,
            "--role",
            &snapshot.role,
            "--uid",
            &id,
        ];
        Self {
            program,
            arguments: words.chain(told.map(str::to_owned)).collect(),
        }
    }

    fn begin(&self) -> Receiver<std::io::Result<Output>> {
        let (done, outcome) = channel();
        let mut command = Command::new(&self.program);
        command.args(&self.arguments).stdin(Stdio::null());
        thread::spawn(move || done.send(command.output()).unwrap_or_default());
        outcome
    }

    fn described(&self, event: Event, reason: Option<&'static str>) -> Event {
        let event = reason
            .into_iter()
            .fold(event, |event, reason| event.detail(c"Reason", reason));
        let words = [&[self.program.clone()], &self.arguments[..]].concat();
        event
            .by(Reporter::Nobody)
            .detail(c"Cmd", self.program.clone())
            .detail(c"Args", words.join(" "))
    }
}

fn failure() -> Event {
    Event::new(Severity::Alarm, c"SpawnProcessFailure")
}

fn printed(output: &Output) -> String {
    let texts = [output.stdout.as_slice(), &output.stderr].concat();
    let shown = &texts[..texts.len().min(MOST_OUTPUT)];
    String::from_utf8_lossy(shown).trim_end().to_owned()
}

async fn copied(host: Native, task: Task) -> Result<i64, Fault> {
    let (outcome, began) = (task.begin(), host.now());
    let mut looked = outcome.try_recv();
    while matches!(looked, Err(TryRecvError::Empty)) && host.now() - began <= LONGEST_COPY {
        host.pause(BETWEEN_LOOKS, Priority::DEFAULT_DELAY).await?;
        looked = outcome.try_recv();
    }
    let (event, status) = match looked {
        Err(_) => (
            task.described(failure(), Some("Command failed, timeout")),
            FAILED,
        ),
        Ok(Err(error)) => {
            let event = task.described(failure(), Some("Command failed to spawn"));
            (event.detail(c"Output", error.to_string()), FAILED)
        }
        Ok(Ok(output)) => {
            let status = output.status.code().map_or(FAILED, i64::from);
            let event = match status {
                0 => task.described(Event::info(c"SpawnProcessCommandStatus"), None),
                _ => task.described(failure(), Some("Command failed")),
            };
            let event = event.detail(c"Output", printed(&output));
            (event.detail(c"Errno", status), status)
        }
    };
    host.report(event);
    Ok(status)
}

impl Copier for NativeCopier {
    fn copy(&self, snapshot: &Snapshot, payload: &str, folder: &str) -> Operation<i64> {
        let task = Task::of(snapshot, payload, folder);
        copied(self.0.host().clone(), task).boxed_local()
    }

    fn print_storage_versions(&self) {
        let storages = self.0.storages.borrow();
        let present = storages
            .iter()
            .filter_map(|(id, server)| Some((id, server.upgrade()?)));
        present.for_each(|(id, server)| {
            let versions = &server.state.versions;
            let event = Event::info(c"StorageVersionInfo").unnamed();
            self.0.host().report(
                event
                    .detail(c"UID", id.abbreviated())
                    .detail(c"Version", versions.current.get().0)
                    .detail(c"DurableVersion", versions.durable.get().0),
            );
        });
    }
}

pub struct NativeSnapshots {
    household: Rc<Household>,
    snapshots: Rc<Snapshots<Native, NativeCopier, NativeCaller>>,
}

fn text(bytes: &Bytes) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

impl NativeSnapshots {
    pub fn open(household: &Rc<Household>) -> Self {
        let host = household.host();
        let folder = household.folder.path().to_string();
        let folders = Folders {
            data: folder.clone(),
            coordination: folder,
        };
        let copier = NativeCopier(household.clone());
        Self {
            household: household.clone(),
            snapshots: Rc::new(Snapshots::new(host.clone(), copier, folders, LEAST_GAP)),
        }
    }

    pub fn receive(&self, asked: Asked<WorkerSnapshotRequest>) {
        let Asked { request, caller } = asked;
        let snapshot = Snapshot {
            id: request.snapshot,
            role: text(&request.role),
        };
        let payload = text(&request.command);
        let received = self
            .snapshots
            .receive(&snapshot, payload, NativeCaller(caller));
        if let Ok(Reception::Started) = received {
            let snapshots = self.snapshots.clone();
            self.household
                .crew
                .add(async move { snapshots.take(snapshot).await });
        }
    }
}
