use crustacean_launch::{
    role::Role,
    settings::{Configuration, Connection, Environment, Reading, Settings, Step, Switch, Topic},
    stop::{Hint, Stop},
};

const SEED: u32 = 7;

fn read_in(environment: Environment, words: &[&str]) -> Reading {
    let words = words.iter().map(|word| word.to_string()).collect();
    Settings::read(words, SEED, environment)
}

fn read(words: &[&str]) -> Reading {
    read_in(Environment::default(), words)
}

fn accepted(words: &[&str]) -> Settings {
    let reading = read(words);
    assert_eq!(reading.stop, None, "{words:?}");
    reading.settings
}

fn complaint(words: &[&str]) -> (String, Hint) {
    match read(words).stop {
        Some(Stop::Refused { complaint, hint }) => (complaint, hint),
        other => panic!("{words:?} led to {other:?}"),
    }
}

fn values(steps: &[Step], topic: Topic) -> Vec<(&str, &str)> {
    let steps = steps.iter().filter(|step| step.topic == topic);
    steps
        .map(|step| (step.name.as_str(), step.value.as_str()))
        .collect()
}

#[test]
fn nothing_given_shows_the_usage() {
    assert_eq!(read(&[]).stop, Some(Stop::Usage));
}

#[test]
fn defaults_are_those_of_the_original() {
    let settings = accepted(&["-p", "127.0.0.1:4500"]);
    let figures = settings.figures;
    assert_eq!(figures.role, Role::Server);
    assert_eq!(figures.seed, SEED);
    assert_eq!(figures.configuration, Configuration::Paxos);
    assert_eq!(figures.fault_injection, Switch::On);
    assert_eq!(figures.memory, 8 << 30);
    assert_eq!(figures.storage_memory, 1 << 30);
    assert_eq!(figures.log_size, 10 << 20);
    assert_eq!(figures.log_total, 100 << 20);
    assert_eq!(settings.connection(), Connection::Found);
}

#[test]
fn questions_end_the_reading() {
    [
        ("--help", Stop::Help),
        ("-?", Stop::Help),
        ("--dev-help", Stop::DeveloperHelp),
        ("--version", Stop::Version),
        ("--build-flags", Stop::BuildFlags),
    ]
    .into_iter()
    .for_each(|(word, stop)| assert_eq!(read(&[word]).stop, Some(stop)));
    let probes = Stop::CodeProbes("all".into());
    assert_eq!(read(&["--code-probes", "all"]).stop, Some(probes));
}

#[test]
fn refusals_speak_like_the_original() {
    [
        (&["--nonsense"][..], "ERROR: unknown option: `--nonsense'\n"),
        (&["-r"], "ERROR: missing argument for option `-r'\n"),
        (&["-r", "king"], "ERROR: Unknown role `king'\n"),
        (&["-b", "yes"], "ERROR: Unknown buggify state `yes'\n"),
        (
            &["-m", "lots"],
            "ERROR: Could not parse memory limit from `lots'\n",
        ),
        (&["-s", "12x"], "ERROR: Could not parse random seed `12x'\n"),
        (&["-c", "queen"], "ERROR: Unknown machine class `queen'\n"),
        (
            &["--tracer", "Radar"],
            "ERROR: Unknown or unsupported tracer: `Radar'",
        ),
        (
            &["-N", "net3"],
            "ERROR: Unknown network implementation `net3'\n",
        ),
    ]
    .into_iter()
    .for_each(|(words, expected)| {
        assert_eq!(complaint(words), (expected.into(), Hint::Given));
    });
}

#[test]
fn seeds_may_be_written_in_any_base() {
    let seed = |text: &str| accepted(&["-s", text]).figures.seed;
    assert_eq!(seed("0x10"), 16);
    assert_eq!(seed("010"), 8);
    assert_eq!(seed("42"), 42);
}

#[test]
fn effects_stay_in_order_even_before_a_refusal() {
    let reading = read(&["--loggroup", "a", "-L", "logs", "-r", "king"]);
    let topics = reading.settings.steps.iter().map(|step| step.topic);
    assert_eq!(
        topics.collect::<Vec<_>>(),
        [Topic::LogGroup, Topic::LogFolder]
    );
}

#[test]
fn prefixed_options_keep_their_names() {
    let settings = accepted(&[
        "--knob_max_metrics",
        "5",
        "--locality-DataHall",
        "West",
        "--test-Depth",
        "3",
        "--cache-memory",
        "5000B",
    ]);
    let steps = &settings.steps;
    assert_eq!(values(steps, Topic::Knob), [("max_metrics", "5")]);
    assert_eq!(values(steps, Topic::Locality), [("datahall", "West")]);
    assert_eq!(values(steps, Topic::TestParameter), [("Depth", "3")]);
    assert_eq!(
        values(steps, Topic::DerivedKnob),
        [("page_cache_4k", "4096")]
    );
}

#[test]
fn seeds_of_a_cluster_need_a_place_to_go() {
    let (both, hint) = complaint(&["--seed-cluster-file", "a", "--seed-connection-string", "b"]);
    assert!(both.contains("may not both be specified"));
    assert_eq!(hint, Hint::Omitted);
    let (missing, _) = complaint(&["--seed-cluster-file", "a"]);
    assert!(missing.contains("-C must be specified as well"));
    let absent = "/nowhere/at/all";
    let from_file = accepted(&["--seed-cluster-file", "a", "-C", absent]);
    assert_eq!(from_file.connection(), Connection::FromSeedFile);
    assert_eq!(from_file.seed(), "a");
    let from_text = accepted(&["--seed-connection-string", "b", "-C", absent]);
    assert_eq!(from_text.connection(), Connection::FromSeedString);
    assert_eq!(from_text.seed(), "b");
}

#[test]
fn metrics_need_a_prefix_only_for_another_cluster() {
    let (missing, _) = complaint(&["-C", "a", "--metrics-cluster", "b"]);
    assert!(missing.contains("a metrics prefix is required"));
    let same = accepted(&["-C", "a", "--metrics-cluster", "a"]);
    assert_eq!(values(&same.steps, Topic::MetricsFile), [("", "")]);
}

#[test]
fn only_some_roles_look_for_a_cluster() {
    let connection = |words: &[&str]| accepted(words).connection();
    assert_eq!(connection(&["-r", "simulation"]), Connection::Unneeded);
    assert_eq!(connection(&["-r", "kvfiledump"]), Connection::Unneeded);
    assert_eq!(connection(&["-r", "test"]), Connection::Found);
    assert_eq!(
        connection(&["-r", "unittests", "-p", "auto:1"]),
        Connection::Found
    );
}

#[test]
fn the_older_log_limit_gives_way_sensibly() {
    let total = |words: &[&str]| {
        let mut settings = accepted(words);
        settings.settle(None).expect("nothing is wrong");
        settings.figures.log_total
    };
    let sized = ["--logsize", "1000B"];
    let with = |more: &[&str]| total(&[&sized[..], more].concat());
    assert_eq!(with(&[]), 100 << 20);
    assert_eq!(with(&["--maxlogs", "3"]), 3000);
    assert_eq!(with(&["--maxlogs", "3", "--maxlogssize", "2000B"]), 2000);
    assert_eq!(with(&["--maxlogs", "3", "--maxlogssize", "0B"]), 3000);
    assert_eq!(with(&["--maxlogs", "0", "--maxlogssize", "2000B"]), 2000);
}

#[test]
fn roles_ask_for_what_they_need() {
    let settled = |words: &[&str], key: Option<&str>| {
        let settled = accepted(words).settle(key);
        settled.err().map(|stop| match stop {
            Stop::Refused { complaint, .. } => complaint,
            other => panic!("{other:?}"),
        })
    };
    let complaint = |text: &str| Some(format!("ERROR: {text}\n"));
    assert_eq!(
        settled(&["-r", "search"], None),
        complaint("please specify a target key")
    );
    assert_eq!(settled(&["-r", "search", "-k", ""], None), None);
    assert_eq!(
        settled(&["-r", "networktestclient"], None),
        complaint("please specify --testservers")
    );
    let change = ["-r", "changeclusterkey"];
    assert_eq!(
        settled(&change, Some("a:b")),
        complaint("please specify --new-cluster-key")
    );
    let renamed = [&change[..], &["--new-cluster-key", "a:b"]].concat();
    assert_eq!(
        settled(&renamed, Some("a:b")),
        complaint("the new cluster key is the same as the old one")
    );
    assert_eq!(settled(&renamed, Some("a:c")), None);
}

#[test]
fn a_test_file_overrides_buggify() {
    let path = std::env::temp_dir().join(format!("launch-{}.txt", std::process::id()));
    let buggify = |text: &str| {
        std::fs::write(&path, text).expect("the folder for temporary files is writable");
        let path = path.to_str().expect("a plain path");
        let mut settings = accepted(&["-r", "simulation", "-b", "on", "-f", path]);
        settings.settle(None).map(|_| settings.figures.buggify)
    };
    assert_eq!(buggify("testTitle=a\n"), Ok(Switch::On));
    assert_eq!(buggify(";buggify=x\n buggify = off\n"), Ok(Switch::Off));
    assert_eq!(buggify("[configuration]\nbuggify = false"), Ok(Switch::Off));
    assert_eq!(
        buggify("buggify=maybe\n"),
        Err(Stop::refused(
            "ERROR: Unknown buggify override state `maybe'\n"
        ))
    );
    std::fs::remove_file(&path).expect("the file was just written");
    let path = path.to_str().expect("a plain path");
    let mut absent = accepted(&["-r", "simulation", "-b", "on", "-f", path]);
    absent.settle(None).expect("a missing file is accepted");
    assert_eq!(absent.figures.buggify, Switch::Off);
}

#[test]
fn the_environment_adds_knobs_and_credentials() {
    let environment = Environment {
        blob_credentials: Some("a::b".into()),
        knobs: vec!["x=1=2".into(), "broken".into()],
    };
    let reading = read_in(environment, &["--blob-credential-file", "c"]);
    let mut settings = reading.settings;
    assert_eq!(
        values(&settings.steps, Topic::BlobCredentials),
        [("", "c"), ("", "a"), ("", "b")]
    );
    let steps = settings.settle(None).expect("nothing is wrong");
    assert_eq!(values(&steps, Topic::Knob), [("x", "1=2")]);
    assert_eq!(
        values(&steps, Topic::MalformedKnob),
        [("", "FDB_KNOB_broken")]
    );
}

#[test]
fn memory_limits_must_fit_each_other() {
    let checked = |words: &[&str]| accepted(words).check_memory(2 << 30);
    assert_eq!(checked(&["-m", "4GiB"]), Ok(()));
    assert_eq!(checked(&["-m", "0"]), Ok(()));
    assert!(checked(&["-m", "2GiB"]).is_err());
    assert!(checked(&["-m", "4GiB", "--memory-vsize", "3GiB"]).is_err());
    assert_eq!(checked(&["-m", "4GiB", "--memory-vsize", "0"]), Ok(()));
}

#[test]
fn a_process_endpoint_has_three_parts() {
    let settings = accepted(&[
        "--process-endpoint",
        "127.0.0.1:4500,1,18446744073709551615",
    ]);
    let expected = "0000000000000001ffffffffffffffff";
    assert_eq!(
        values(&settings.steps, Topic::FlowProcessEndpoint),
        [("127.0.0.1:4500", expected)]
    );
    let (parts, _) = complaint(&["--process-endpoint", "a,b"]);
    assert!(parts.ends_with("got 2\n"));
    let (token, _) = complaint(&["--process-endpoint", "127.0.0.1:1,x,2"]);
    assert_eq!(token, "Could not parse token x,2\n");
}
