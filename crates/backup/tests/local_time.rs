use crustacean_backup::local_time::LocalTime;

#[test]
fn reads_what_it_writes() {
    for epochs in (0..i64::from(i32::MAX)).step_by(7_654_321) {
        let time = LocalTime(epochs);
        assert_eq!(LocalTime::parse(&time.to_string()), Some(time));
    }
}

#[test]
fn honours_the_zone_of_the_text() {
    let same = [
        ("2019/03/18.17:51:11-0600", "2019/03/18.16:51:11-0700"),
        ("2019/03/31.22:45:07-0700", "2019/04/01.03:45:07-0200"),
        ("2019/03/31.22:45:07+0030", "2019/04/01.04:00:07+0545"),
    ];
    for (left, right) in same {
        assert_eq!(LocalTime::parse(left), LocalTime::parse(right));
    }
    assert_eq!(
        LocalTime::parse("2019/03/18.17:51:11+0000"),
        Some(LocalTime(1_552_931_471))
    );
}

#[test]
fn refuses_other_forms() {
    for text in [
        "",
        "2019",
        "2019-03-18 17:51:11+0000",
        "2019/03/18.17:51:11",
    ] {
        assert_eq!(LocalTime::parse(text), None);
    }
}
