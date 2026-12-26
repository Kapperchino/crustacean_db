use std::time::Duration;

use crustacean_monitor::{
    errand::Errand,
    journal::{Journal, Outlet},
    recipe::{Chatter, Delays, Fitness, OnChange, Recipe},
};
use crustacean_options::{ini::Ini, number};

const CONFIGURATION: &str = "\u{feff}; comment
[General]
restart-delay = 60
restart_backoff = 2.5
delete-envvars = ONE  TWO
[server]
command = /usr/bin/server  --first
port = $ID
[server.4500]
initial-restart-delay = 3
flag_loud = true
flag-calm = false
kill-on-configuration-change = no
[broken.1]
command = server
flag_loud = perhaps
[unnamed.1]
";

fn journal() -> Journal {
    Journal {
        group: "test".into(),
        outlet: Outlet::Console,
    }
}

fn recipe(section: &str, id: &str) -> Recipe {
    let ini = Ini::read(CONFIGURATION.as_bytes());
    Recipe::read(&journal(), &ini, section, id)
}

#[test]
fn a_process_is_described_by_its_sections() {
    let recipe = recipe("server", "server.4500");
    let words = ["/usr/bin/server", "--first", "--loud", "--port=4500"];
    assert_eq!(recipe.words, words);
    assert_eq!(recipe.fitness, Fitness::Fit);
    assert_eq!(recipe.manner.chatter, Chatter::Spoken);
    assert_eq!(recipe.manner.on_change, OnChange::Keep);
    assert_eq!(recipe.manner.removed_variables, ["ONE", "TWO"]);
    let expected = Delays {
        initial: 3,
        longest: 60,
        backoff: 2.5,
        reset_interval: 60,
    };
    assert_eq!(recipe.delays, expected);
}

#[test]
fn a_mistake_makes_a_recipe_unusable() {
    let flagged = recipe("broken", "broken.1");
    assert_eq!(flagged.fitness, Fitness::Broken);
    assert_eq!(flagged.words, ["server"]);
    let unnamed = recipe("unnamed", "unnamed.1");
    assert_eq!(unnamed.fitness, Fitness::Broken);
}

#[test]
fn restarts_are_delayed_more_and_more() {
    let mut errand = Errand::new(&journal(), recipe("server", "server.4500"));
    errand.started(Duration::ZERO);
    let delays = std::iter::repeat_with(|| errand.next_delay().as_secs());
    let delays = delays.take(6).collect::<Vec<_>>();
    let expected = [2..=4, 7..=9, 17..=21, 42..=52, 54..=66, 54..=66];
    delays
        .iter()
        .zip(&expected)
        .for_each(|(delay, range)| assert!(range.contains(delay), "{delay} {range:?}"));
}

#[test]
fn sizes_have_units() {
    let cases = [
        ("8", 8 << 20),
        ("8B", 8),
        ("8KB", 8_000),
        ("8KiB", 8 << 10),
        ("8GiB", 8 << 30),
        ("1TB", 1_000_000_000_000),
        ("8 GiB", 0),
        ("8gib", 0),
        ("GiB", 0),
        ("", 0),
    ];
    cases
        .iter()
        .for_each(|(text, expected)| assert_eq!(number::size(text), *expected, "{text}"));
}

#[test]
fn an_unclosed_heading_swallows_the_next_key() {
    let ini = Ini::read(b"[one.1\njunk\n  key = value\nother=2\n[ two ] more\n=none\nx\n");
    let sections = ini.sections().collect::<Vec<_>>();
    assert_eq!(sections, ["one.1\njunk\n  key", "two"]);
    assert_eq!(ini.value("one.1\njunk\n  key", "OTHER"), Some("2"));
    assert_eq!(ini.keys("two").count(), 0);
}
