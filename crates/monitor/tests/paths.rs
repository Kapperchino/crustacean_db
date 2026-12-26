use std::{env, fs, os::unix::fs::symlink};

use crustacean_monitor::{
    journal::{Journal, Outlet},
    paths::{self, Links, absolute, cleaned, joined, parent, popped},
};

fn journal() -> Journal {
    Journal {
        group: "test".into(),
        outlet: Outlet::Console,
    }
}

#[test]
fn the_last_part_is_removed() {
    let cases = [
        ("a", ""),
        ("a/", ""),
        ("a///", ""),
        ("a///..", "a/"),
        ("a///../", "a/"),
        ("a///..//", "a/"),
        ("/", "/"),
        ("/a", "/"),
        ("/a/b", "/a/"),
        ("/a/b/", "/a/"),
        ("/a/b/..", "/a/b/"),
    ];
    cases
        .iter()
        .for_each(|(given, expected)| assert_eq!(popped(given), *expected, "{given}"));
}

#[test]
fn paths_are_cleaned() {
    let cases = [
        ("/", "/"),
        ("..", ".."),
        ("../.././", "../.."),
        ("///.///", "/"),
        ("/a/b/.././../c/./././////./d/..//", "/c"),
        ("a/b/.././../c/./././////./d/..//", "c"),
        ("a/b/.././../c/./././////./d/..//..", "."),
        ("a/b/.././../c/./././////./d/..//../..", ".."),
        ("../a/b/..//", "../a"),
        ("/..", "/"),
        ("/../foo/bar///", "/foo/bar"),
        ("/a/b/../.././../", "/"),
        (".", "."),
    ];
    cases
        .iter()
        .for_each(|(given, expected)| assert_eq!(cleaned(given), *expected, "{given}"));
}

#[test]
fn links_are_followed_or_kept() {
    let place = env::temp_dir().join(format!("crustacean-monitor-{}", std::process::id()));
    fs::create_dir_all(&place).unwrap();
    env::set_current_dir(&place).unwrap();
    paths::make_directories("simfdb/backups/one/two/three").unwrap();
    symlink("one/two", "simfdb/backups/four").unwrap();
    symlink("../backups/four", "simfdb/backups/five").unwrap();
    let journal = journal();
    let here = absolute(&journal, ".", Links::Followed).unwrap();
    let within = |path: &str| joined(&here, path);
    let above = cleaned(&within("..")) + "/";
    let (followed, kept) = (Links::Followed, Links::Kept);

    let whole = [
        (
            "simfdb/backups/five/../two",
            followed,
            within("simfdb/backups/one/two"),
        ),
        (
            "simfdb/backups/five/../three",
            followed,
            within("simfdb/backups/one/three"),
        ),
        (
            "simfdb/backups/five/../three/../four",
            followed,
            within("simfdb/backups/one/four"),
        ),
        ("/", kept, "/".into()),
        ("/foo//bar//baz/.././", kept, "/foo/bar".into()),
        ("/", followed, "/".into()),
        ("", followed, String::new()),
        (".", followed, here.clone()),
        ("/a", followed, "/a".into()),
        ("one/two/three/four", kept, within("one/two/three/four")),
        ("one/two/three/./four", kept, within("one/two/three/four")),
        ("one/two/three/./four/..", kept, within("one/two/three")),
        ("one/./two/../three/./four", kept, within("one/three/four")),
        (
            "simfdb/backups/four/../two",
            kept,
            within("simfdb/backups/two"),
        ),
        (
            "simfdb/backups/five/../two",
            kept,
            within("simfdb/backups/two"),
        ),
        ("foo/./../foo2/./bar//", kept, within("foo2/bar")),
        ("foo/./../foo2/./bar//", followed, within("foo2/bar")),
    ];
    let parents = [
        (
            "simfdb/backups/five/../two",
            followed,
            within("simfdb/backups/one/"),
        ),
        (
            "simfdb/backups/five/../three",
            followed,
            within("simfdb/backups/one/"),
        ),
        ("", followed, String::new()),
        ("/", followed, "/".into()),
        ("/a", followed, "/".into()),
        (".", kept, above),
        ("./foo", kept, cleaned(&here) + "/"),
        ("one/two/three/four", kept, within("one/two/three/")),
        ("one/two/three/./four", kept, within("one/two/three/")),
        ("one/two/three/./four/..", kept, within("one/two/")),
        ("one/./two/../three/./four", kept, within("one/three/")),
        (
            "simfdb/backups/four/../two",
            kept,
            within("simfdb/backups/"),
        ),
        (
            "simfdb/backups/five/../two",
            kept,
            within("simfdb/backups/"),
        ),
        ("foo/./../foo2/./bar//", kept, within("foo2/")),
        ("foo/./../foo2/./bar//", followed, within("foo2/")),
    ];
    whole.iter().for_each(|(given, links, expected)| {
        let found = absolute(&journal, given, *links).unwrap_or_default();
        assert_eq!(found, *expected, "{given} {links:?}");
    });
    parents.iter().for_each(|(given, links, expected)| {
        assert_eq!(
            parent(&journal, given, *links),
            *expected,
            "{given} {links:?}"
        );
    });
    env::set_current_dir("/").unwrap();
    fs::remove_dir_all(&place).unwrap();
}
