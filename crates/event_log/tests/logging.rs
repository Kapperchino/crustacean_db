use std::{
    fs,
    path::{Path, PathBuf},
    process,
};

use crustacean_core::error::ErrorCode;
use crustacean_event_log::{
    calendar,
    fields::printable,
    format::Format,
    log::{EventLog, Settings},
    number::general,
};
use crustacean_reactor::journal::Journal;
use crustacean_runtime::{
    event::{Event, Length, Severity},
    fault::Fault,
};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let own = format!("crustacean-{}-{name}", process::id());
        let path = std::env::temp_dir().join(own);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn files(&self) -> Vec<String> {
        let files = fs::read_dir(&self.0).unwrap();
        let mut names: Vec<String> = files
            .map(|file| file.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn text(&self, name: &str) -> String {
        fs::read_to_string(self.0.join(name)).unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap_or_default();
    }
}

fn settings(directory: &Path) -> Settings {
    Settings {
        directory: directory.to_owned(),
        base: "trace".to_owned(),
        address: Some("127.0.0.1:4500".parse().unwrap()),
        identifier: None,
        group: "default".to_owned(),
        format: Format::Xml,
        least_severity: Severity::Info,
        roll_bytes: 0,
        most_bytes: 0,
        partial_suffix: String::new(),
    }
}

fn without_changing_parts(line: &str) -> String {
    let changing = ["DateTime", "ThreadID"];
    line.split("\" ")
        .filter(|part| !changing.iter().any(|name| part.starts_with(name)))
        .collect::<Vec<_>>()
        .join("\" ")
}

#[test]
fn an_event_is_written_like_upstream_writes_it() {
    let scratch = Scratch::new("event");
    let log = EventLog::open(settings(&scratch.0)).unwrap();
    log.add_role("SS");
    log.add_role("CC");
    let fault = Fault::genuine(ErrorCode::FILE_NOT_FOUND);
    log.write(
        12.25,
        Event::info(c"FileOpenError")
            .about([0xab, 0xcd])
            .because(fault)
            .detail(c"Flags", 3_i64)
            .detail(c"Share", 0.5)
            .detail(c"Path", "a<b>\\c"),
    );
    drop(log);
    let files = scratch.files();
    assert_eq!(files.len(), 1);
    assert!(files[0].starts_with("trace.127.0.0.1.4500."));
    assert!(files[0].ends_with(".0.1.xml"));
    let text = scratch.text(&files[0]);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "<?xml version=\"1.0\"?>");
    assert_eq!(lines[1], "<Trace>");
    assert_eq!(
        without_changing_parts(lines[2]),
        "<Event Severity=\"10\" Time=\"12.250000\" Type=\"FileOpenError\" \
         ID=\"00000000000000ab\" Error=\"file_not_found\" \
         ErrorDescription=\"File not found\" ErrorCode=\"1511\" Flags=\"3\" Share=\"0.5\" \
         Path=\"a&lt;b&gt;\\\\c\" Machine=\"127.0.0.1:4500\" LogGroup=\"default\" \
         Roles=\"CC,SS\" />"
    );
    assert_eq!(lines[3], "</Trace>");
}

#[test]
fn a_log_that_was_opened_early_learns_its_address_and_group() {
    let scratch = Scratch::new("early");
    let log = EventLog::open(Settings {
        address: None,
        ..settings(&scratch.0)
    })
    .unwrap();
    log.annotate_all("ClientDescription", "primary".to_owned());
    log.write(1.0, Event::info(c"First"));
    log.locate(settings(&scratch.0).address.unwrap());
    log.join("web");
    log.write(2.0, Event::info(c"Second"));
    drop(log);
    let files = scratch.files();
    assert!(files[0].starts_with("trace.0.0.0.0."));
    let text = scratch.text(&files[0]);
    let lines: Vec<&str> = text.lines().collect();
    assert!(!lines[2].contains("Machine=") && lines[2].contains("LogGroup=\"default\""));
    assert!(lines[3].contains("Machine=\"127.0.0.1:4500\" LogGroup=\"web\""));
    assert!(lines[3].contains("ClientDescription=\"primary\""));
}

#[test]
fn a_log_without_a_folder_can_be_closed() {
    let log = EventLog::open(Settings {
        directory: "/no/such/folder".into(),
        ..settings(std::path::Path::new("/"))
    })
    .unwrap();
    log.write(1.0, Event::info(c"Lost"));
    drop(log);
}

#[test]
fn repeated_events_are_counted_instead_of_written() {
    let scratch = Scratch::new("repeated");
    let log = EventLog::open(settings(&scratch.0)).unwrap();
    let event = || Event::info(c"Busy").unnamed().once_per_second();
    for tenth in 0..15 {
        log.write(f64::from(tenth) / 10.0, event());
    }
    drop(log);
    let text = scratch.text(&scratch.files()[0]);
    let counts: Vec<&str> = text
        .split("SuppressedEventCount=\"")
        .skip(1)
        .map(|rest| rest.split('"').next().unwrap())
        .collect();
    assert_eq!(counts, ["0", "9"]);
}

#[test]
fn a_new_file_repeats_the_latest_events() {
    let scratch = Scratch::new("rolled");
    let log = EventLog::open(Settings {
        roll_bytes: 1_000,
        ..settings(&scratch.0)
    })
    .unwrap();
    let role = Event::info(c"Role").unnamed().tracked("role".to_owned());
    log.write(1.0, role);
    for number in 0..20_i64 {
        log.write(
            2.0,
            Event::info(c"Filler").unnamed().detail(c"Number", number),
        );
    }
    log.flush(3.0);
    log.write(4.0, Event::info(c"Later").unnamed());
    drop(log);
    let files = scratch.files();
    assert_eq!(files.len(), 2);
    let second = scratch.text(&files[1]);
    assert!(files[1].ends_with(".0.2.xml"));
    assert!(second.contains("Time=\"3.000000\" OriginalTime=\"1.000000\""));
    assert!(second.contains("TrackLatestType=\"Rolled\""));
    assert!(second.contains("Type=\"Later\""));
    assert!(!second.contains("Filler"));
}

#[test]
fn long_details_are_cut_and_long_events_are_replaced() {
    let scratch = Scratch::new("long");
    let log = EventLog::open(settings(&scratch.0)).unwrap();
    let long = "x".repeat(600);
    log.write(
        1.0,
        Event::info(c"Long").unnamed().detail(c"Text", long.clone()),
    );
    let many = (0..10).fold(Event::info(c"Huge").unnamed(), |event, _| {
        event.detail(c"Text", long.clone())
    });
    log.write(2.0, many.clone());
    log.write(3.0, many.limited_to(Length::Unlimited));
    drop(log);
    let text = scratch.text(&scratch.files()[0]);
    assert!(text.contains(&format!("Text=\"{}...\"", "x".repeat(495))));
    assert_eq!(text.matches("Type=\"TraceEventOverflow\"").count(), 1);
    assert_eq!(text.matches("Type=\"Huge\"").count(), 1);
}

#[test]
fn numbers_look_like_printf() {
    let spelled = [
        (0.0, "0"),
        (0.5, "0.5"),
        (1e6, "1e+06"),
        (123456.0, "123456"),
        (1234567.0, "1.23457e+06"),
        (0.0001, "0.0001"),
        (0.00001234, "1.234e-05"),
        (-2.5, "-2.5"),
        (99999.95, "99999.9"),
        (99999.96, "100000"),
        (999999.5, "1e+06"),
    ];
    for (number, expected) in spelled {
        assert_eq!(general(number), expected);
    }
}

#[test]
fn dates_and_binary_text_are_readable() {
    assert_eq!(calendar::spelled(0), "1970-01-01T00:00:00Z");
    assert_eq!(calendar::spelled(951_782_399), "2000-02-28T23:59:59Z");
    assert_eq!(calendar::spelled(951_782_400), "2000-02-29T00:00:00Z");
    assert_eq!(calendar::spelled(1_798_502_400), "2026-12-29T00:00:00Z");
    assert_eq!(printable(b"a\\b\x00\xff"), "a\\\\b\\x00\\xff");
}
