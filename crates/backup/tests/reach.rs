use crustacean_backup::tool::{
    console::{Console, Terminal},
    front::{Errand, Front},
    manual::{Manual, Release},
    reach::{Reach, Tracing},
};
use crustacean_runtime::fault::Fault;

struct Nobody;

impl Console for Nobody {
    fn say(&self, _line: &str) {}

    fn complain(&self, _line: &str) {}

    fn reason(&self, fault: Fault) -> String {
        format!("code {}", fault.code.0)
    }
}

impl Terminal for Nobody {
    fn read(&self, _path: &str) -> Result<Vec<u8>, Fault> {
        Err(Fault::MISSING)
    }
}

fn errand(line: &str) -> Errand {
    let manual = Manual {
        release: Release {
            package: String::new(),
            version: String::new(),
            source: String::new(),
            protocol: 0,
            build: String::new(),
        },
        cluster_file: String::new(),
        time_format: String::new(),
        interval_seconds: 1,
        url_forms: Vec::new(),
    };
    let front = Front {
        terminal: &Nobody,
        manual: &manual,
        versions_per_second: 1_000_000,
    };
    let words: Vec<String> = line.split(' ').map(String::from).collect();
    front
        .receive(&words[0], &words[1..])
        .unwrap_or_else(|exit| panic!("{line} was refused: {exit:?}"))
}

#[test]
fn every_command_reaches_what_it_needs() {
    let cluster = Reach::Cluster(Tracing::Left);
    let traced = Reach::Cluster(Tracing::Started);
    [
        ("fdbbackup start -d /x", cluster),
        ("fdbbackup tags -C f", cluster),
        ("fdbbackup cleanup -C f", cluster),
        ("fdbbackup expire -d /x", Reach::Traces),
        (
            "fdbbackup expire -d /x --expire-before-version 1",
            Reach::Traces,
        ),
        (
            "fdbbackup expire -d /x --expire-before-timestamp now",
            traced,
        ),
        (
            "fdbbackup expire -d /x --restorable-after-timestamp now",
            traced,
        ),
        ("fdbbackup describe -d /x", Reach::Traces),
        ("fdbbackup describe -d /x --version-timestamps", traced),
        ("fdbbackup query -d /x", Reach::Traces),
        ("fdbbackup dump -d /x", Reach::Traces),
        ("fdbbackup delete -d /x", Reach::Traces),
        ("fdbbackup list -b /x", Reach::Traces),
        ("backup_agent -C f", cluster),
        ("fdbrestore start -r /x", Reach::Destination),
        ("fdbrestore start -r /x -n", Reach::Traces),
        ("fastrestore_tool start -r /x -n", Reach::Traces),
        ("fdbdr status -s f -d g", Reach::Pair),
        ("fdbdr abort -s f -d g --dstonly", Reach::Pair),
        ("dr_agent -s f -d g", Reach::Pair),
    ]
    .into_iter()
    .for_each(|(line, reach)| assert_eq!(Reach::from(&errand(line)), reach, "{line}"));
}

#[test]
fn an_errand_remembers_how_it_was_called() {
    let errand = errand("/bin/fdbbackup TAGS -C f");
    assert_eq!(errand.name, "/bin/fdbbackup");
    assert_eq!(errand.word, "TAGS");
}
