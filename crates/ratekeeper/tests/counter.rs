mod bench;

use bench::{Bench, tag};
use crustacean_ratekeeper::{
    counter::{BusyTag, Increase, Interval, Sampling, TagCounter, TopTags},
    tag::TagName,
};

const EVERY_READ: Sampling = Sampling {
    sample_rate: 1.0,
    least_rate: 0,
};

fn names(busiest: &[BusyTag]) -> Vec<&[u8]> {
    let mut names: Vec<&[u8]> = busiest.iter().map(|busy| busy.tag.as_bytes()).collect();
    names.sort_unstable();
    names
}

fn increase(top: &mut TopTags, name: &str, previous: i32, amount: i32) {
    top.increase(&tag(name), Increase { previous, amount });
}

#[test]
fn the_tags_with_the_highest_counts_are_tracked() {
    let interval = |total| Interval {
        elapsed: 1.0,
        total,
    };
    let mut top = TopTags::new(2);
    assert!(top.busiest(interval(0.0), EVERY_READ).is_empty());
    increase(&mut top, "a", 0, 1);
    assert_eq!(names(&top.busiest(interval(1.0), EVERY_READ)), [b"a"]);
    increase(&mut top, "b", 0, 2);
    increase(&mut top, "c", 0, 3);
    assert_eq!(names(&top.busiest(interval(6.0), EVERY_READ)), [b"b", b"c"]);
    increase(&mut top, "a", 1, 3);
    let busiest = top.busiest(interval(9.0), EVERY_READ);
    assert_eq!(names(&busiest), [b"a", b"c"]);
    assert!(busiest.iter().any(|busy| busy.busyness == 4.0 / 9.0));
    top.clear();
    assert!(top.busiest(interval(0.0), EVERY_READ).is_empty());
}

#[test]
fn an_interval_reports_the_busy_tags_of_the_time_before_it() {
    let bench = Bench::default();
    let sampling = Sampling {
        sample_rate: 0.5,
        least_rate: 100,
    };
    let (busy, idle) = (tag("busy"), tag("idle"));
    let name = |tag| TagName::from(tag);
    let mut counter = TagCounter::new(bench.clone(), 2);
    bench.move_to(1.0);
    counter.start_interval(sampling);
    assert!(counter.busiest().is_empty());
    assert_eq!(bench.reported(c"BusiestReadTag"), 0);
    counter.add([name(&busy)].into_iter(), 300);
    counter.add([name(&idle)].into_iter(), 100);
    bench.move_to(3.0);
    counter.start_interval(sampling);
    let expected = BusyTag {
        tag: busy.clone(),
        rate: 300.0,
        busyness: 0.75,
    };
    assert_eq!(counter.busiest(), [expected]);
    assert_eq!(bench.reported(c"BusiestReadTag"), 1);
    assert_eq!(bench.reported(c"BusyReadTag"), 1);
    bench.move_to(4.0);
    counter.start_interval(sampling);
    assert!(counter.busiest().is_empty());
}
