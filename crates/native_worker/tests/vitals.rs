mod town;

use std::{
    collections::BTreeSet,
    fs::File,
    io::Write,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use town::{Event, Program, Town, eventually};

const ACTIVE: Duration = Duration::from_secs(22);
const MACHINE: &str = "MachineMetrics";
const PROCESS: &str = "ProcessMetrics";
const NETWORK: &str = "NetworkMetrics";

fn number(event: &Event, name: &str) -> f64 {
    let text = event.get(name).unwrap_or_else(|| panic!("no {name}"));
    text.parse().unwrap()
}

fn names(event: &Event) -> BTreeSet<String> {
    event.keys().cloned().collect()
}

struct Course(Vec<Event>);

impl Course {
    fn of(town: &Town, member: usize, kind: &str) -> Self {
        Self(town.events_of(member, kind))
    }

    fn last(&self, name: &str) -> f64 {
        number(self.0.last().unwrap(), name)
    }

    fn sum(&self, name: &str) -> f64 {
        self.0.iter().map(|event| number(event, name)).sum()
    }

    fn rate(&self, name: &str) -> f64 {
        self.sum(name) / self.sum("Elapsed")
    }

    fn megabits(&self, name: &str) -> f64 {
        let sent = |event: &Event| number(event, name) * number(event, "Elapsed");
        self.0.iter().map(sent).sum()
    }
}

struct Sampler {
    samples: Arc<Mutex<Vec<(f64, Loopback)>>>,
    stage: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

impl Sampler {
    fn start() -> Self {
        let samples: Arc<Mutex<Vec<(f64, Loopback)>>> = Arc::default();
        let stage = Arc::new(AtomicBool::new(true));
        let (shared, running) = (samples.clone(), stage.clone());
        let thread = thread::spawn(move || {
            while running.load(Ordering::Relaxed) {
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
                let sample = (now.as_secs_f64(), Loopback::so_far());
                shared.lock().unwrap().push(sample);
                thread::sleep(Duration::from_millis(100));
            }
        });
        Self {
            samples,
            stage,
            thread,
        }
    }

    fn finish(self) -> Vec<(f64, Loopback)> {
        self.stage.store(false, Ordering::Relaxed);
        self.thread.join().unwrap();
        self.samples.lock().unwrap().clone()
    }
}

fn traffic_during(samples: &[(f64, Loopback)], course: &Course) -> Loopback {
    let nearest = |time: f64| {
        let distance = |sample: &&(f64, Loopback)| (sample.0 - time).abs();
        let samples = samples.iter();
        let nearest = samples.min_by(|left, right| distance(left).total_cmp(&distance(right)));
        nearest.unwrap().1
    };
    let (first, last) = (course.0.first().unwrap(), course.0.last().unwrap());
    let begin = nearest(number(first, "Time") - number(first, "Elapsed"));
    let end = nearest(number(last, "Time"));
    Loopback {
        packets: end.packets - begin.packets,
        bytes: end.bytes - begin.bytes,
    }
}

fn disturb(town: &Town) {
    let began = Instant::now();
    let path = town.folder.join("ballast");
    while began.elapsed() < ACTIVE {
        let mut file = File::create(&path).unwrap();
        (0..20).for_each(|_| {
            file.write_all(&[7; 1 << 20]).unwrap();
            file.sync_all().unwrap();
        });
        town.console("status json");
    }
}

fn close(what: &str, original: f64, native: f64, share: f64) -> bool {
    let distance = (original - native).abs();
    let is_close = distance <= share * original.abs().max(native.abs());
    println!("{what}: original {original}, native {native}, close {is_close}");
    is_close
}

fn listed(process: u32, column: &str) -> f64 {
    let asked = Command::new("ps")
        .args(["-o", &format!("{column}="), "-p", &process.to_string()])
        .output()
        .unwrap();
    String::from_utf8(asked.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[derive(Clone, Copy, Debug)]
struct Loopback {
    packets: f64,
    bytes: f64,
}

impl Loopback {
    fn so_far() -> Self {
        let mut asked = Command::new("netstat");
        asked.args(["-ibn", "-I", "lo0"]);
        let told = String::from_utf8(asked.output().unwrap().stdout).unwrap();
        let line = told.lines().find(|line| line.contains("<Link")).unwrap();
        let fields: Vec<&str> = line.split_whitespace().collect();
        let from_end = |place: usize| fields[fields.len() - place].parse().unwrap();
        Self {
            packets: from_end(4),
            bytes: from_end(2),
        }
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_native_process_measures_what_an_original_one_measures() {
    let mut town = Town::found(&["unset"]);
    let sampler = Sampler::start();
    let members = [
        town.join(Program::Original, "coordinator"),
        town.join(Program::Native, "coordinator"),
    ];
    disturb(&town);
    let courses = |kind| members.map(|member| Course::of(&town, member, kind));
    eventually(20, "some intervals", || {
        let measured = courses(MACHINE);
        (measured.iter().all(|course| course.0.len() > 3)).then_some(())
    });

    let samples = sampler.finish();
    let [original, native] = courses(MACHINE);
    assert_eq!(names(&original.0[0]), names(&native.0[0]));
    let machine = [
        close(
            "TotalMemory",
            original.last("TotalMemory"),
            native.last("TotalMemory"),
            0.05,
        ),
        close(
            "CPUSeconds",
            original.rate("CPUSeconds"),
            native.rate("CPUSeconds"),
            0.35,
        ),
        close(
            "CommittedMemory",
            original.last("CommittedMemory"),
            native.last("CommittedMemory"),
            0.03,
        ),
    ];
    assert_eq!(machine, [true; 3]);
    let available = |course: &Course| course.sum("AvailableMemory") / course.0.len() as f64;
    let distance = (available(&original) - available(&native)).abs();
    println!("AvailableMemory differs by {distance}");
    assert!(distance < 0.03 * original.last("TotalMemory"));
    let traffic = traffic_during(&samples, &native);
    let (megabits, packets) = (traffic.bytes * 8e-6, traffic.packets);
    let loopback = [
        close(
            "MbpsSent (netstat)",
            megabits,
            native.megabits("MbpsSent"),
            0.1,
        ),
        close(
            "MbpsReceived (netstat)",
            megabits,
            native.megabits("MbpsReceived"),
            0.1,
        ),
        close("OutSegs (netstat)", packets, native.sum("OutSegs"), 0.1),
    ];
    println!(
        "the original says {} for MbpsSent",
        original.megabits("MbpsSent")
    );
    assert_eq!(loopback, [true; 3]);
    assert!(packets > 1_000.0);

    let [original, native] = courses(PROCESS);
    let missing: Vec<String> = names(&original.0[0])
        .difference(&names(&native.0[0]))
        .cloned()
        .collect();
    println!("only the original reports {missing:?}");
    assert!(names(&native.0[0]).is_subset(&names(&original.0[0])));
    let drive = [
        close(
            "DiskTotalBytes",
            original.last("DiskTotalBytes"),
            native.last("DiskTotalBytes"),
            0.0,
        ),
        close(
            "DiskFreeBytes",
            original.last("DiskFreeBytes"),
            native.last("DiskFreeBytes"),
            0.02,
        ),
        close(
            "DiskWritesCount",
            original.last("DiskWritesCount"),
            native.last("DiskWritesCount"),
            0.001,
        ),
        close(
            "DiskReadsCount",
            original.last("DiskReadsCount"),
            native.last("DiskReadsCount"),
            0.001,
        ),
        close(
            "DiskWrites",
            original.rate("DiskWrites"),
            native.rate("DiskWrites"),
            0.4,
        ),
        close(
            "DiskWriteSeconds",
            original.rate("DiskWriteSeconds"),
            native.rate("DiskWriteSeconds"),
            0.4,
        ),
        close(
            "DiskIdleSeconds",
            original.rate("DiskIdleSeconds"),
            native.rate("DiskIdleSeconds"),
            0.4,
        ),
    ];
    assert_eq!(drive, [true; 7]);
    assert!(native.sum("DiskWrites") > 100.0);
    ["DiskWriteSectors", "DiskReadSectors", "DiskQueueDepth"]
        .iter()
        .for_each(|name| assert_eq!((original.sum(name), native.sum(name)), (0.0, 0.0), "{name}"));

    let process = town.process_id(members[1]);
    let resident = listed(process, "rss") * 1_024.0;
    assert!(close(
        "ResidentMemory (ps)",
        resident,
        native.last("ResidentMemory"),
        0.2
    ));
    assert!(native.sum("CPUSeconds") > 0.0);
    assert!(native.sum("MainThreadCPUSeconds") <= native.sum("CPUSeconds") + 0.01);
    assert!(native.sum("MbpsReceived") > 0.0 && native.sum("MbpsSent") > 0.0);

    let [_, native] = courses(NETWORK);
    let busy = native.sum("PriorityStarvedBelow1");
    let worked = Course::of(&town, members[1], PROCESS).sum("MainThreadCPUSeconds");
    println!("run loop busy {busy}, main thread worked {worked}");
    assert!(busy > 0.0 && busy < native.sum("Elapsed") / 2.0);
    assert!(
        town.events_of(members[1], "SystemStatisticsUnavailable")
            .is_empty()
    );
}
