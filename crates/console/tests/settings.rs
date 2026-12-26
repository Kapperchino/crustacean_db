use std::cell::RefCell;

use crustacean_console::settings::{Choice, Knob, Settings, Stop};

fn read(words: &[&str]) -> Result<Settings, Stop> {
    Settings::read(words.iter().map(|word| word.to_string()), |_| ())
}

#[test]
fn choices_keep_the_last_text() {
    let settings = read(&[
        "-C",
        "a",
        "--cluster_file=b",
        "--knob-some-name",
        "5",
        "--log",
    ]);
    let settings = settings.expect("settings");
    assert_eq!(settings.text(Choice::ClusterFile), Some("b"));
    assert!(settings.has(Choice::Trace));
    let knob = Knob {
        name: "some_name".into(),
        value: "5".into(),
    };
    assert_eq!(settings.knobs, [knob]);
}

#[test]
fn numbers_are_checked() {
    let limits = read(&["--memory", "1GiB", "--timeout=-1", "--exec", "status"]);
    let limits = limits.expect("settings");
    assert_eq!((limits.memory, limits.timeout), (1 << 30, -1));
    let refused = |text: &str| Err(Stop::Refused(text.into()));
    assert_eq!(
        read(&["--timeout", "5"]),
        refused("ERROR: --timeout may only be specified with --exec\n")
    );
    assert_eq!(
        read(&["--timeout", "5x"]),
        refused("ERROR: invalid timeout 5x\n")
    );
    assert_eq!(
        read(&["--api-version", "600"]),
        refused("ERROR: api version 600 is not supported. (Min: 700, Max: 730)\n")
    );
    assert_eq!(read(&["stray"]), Err(Stop::Misused));
}

#[test]
fn a_warning_is_given_even_when_reading_stops() {
    let warnings = RefCell::new(Vec::new());
    let words = ["--trace-format", "csv", "--version"].map(str::to_owned);
    let stopped = Settings::read(words, |text| warnings.borrow_mut().push(text.to_owned()));
    assert_eq!(stopped, Err(Stop::Version));
    let wanted = ["WARNING: Unrecognized trace format `csv'\n"];
    assert_eq!(warnings.into_inner(), wanted);
}
