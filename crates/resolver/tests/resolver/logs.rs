use crustacean_core::version::Version;
use crustacean_resolver::logs::{LogChain, LogId, LogLink};

fn link(log: u16, previous: i64) -> LogLink {
    LogLink {
        log: LogId(log),
        previous: Version(previous),
    }
}

#[test]
fn each_log_learns_the_version_it_saw_last() {
    let mut chain = LogChain::over(3);
    let all = chain.all();
    assert_eq!(
        chain.extend(&all[1..], Version(10), Version(20)),
        [link(1, 10), link(2, 10)]
    );
    assert_eq!(
        chain.extend(&all[..2], Version(20), Version(30)),
        [link(0, 10), link(1, 20)]
    );
    assert_eq!(
        chain.extend(&all, Version(30), Version(40)),
        [link(0, 30), link(1, 30), link(2, 20)]
    );
}

#[test]
fn a_chain_without_logs_links_nothing() {
    let mut chain = LogChain::over(0);
    let all = chain.all();
    assert_eq!(chain.extend(&all, Version(1), Version(2)), []);
}
