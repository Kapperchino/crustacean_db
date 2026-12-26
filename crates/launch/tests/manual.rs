use crustacean_launch::manual::{Audience, Release, usage};

fn shown(audience: Audience) -> String {
    let release = Release {
        package: "7.3",
        version: "7.3.63",
        cluster_file: "/etc/foundationdb/fdb.cluster",
    };
    usage(&release, "fdbserver", audience)
}

#[test]
fn descriptions_are_wrapped() {
    let usage = shown(Audience::Everyone);
    assert!(usage.starts_with(
        "FoundationDB 7.3 (v7.3.63)\nUsage: fdbserver -p ADDRESS [OPTIONS]\n\n  \
         -p ADDRESS, --public-address ADDRESS\n                 Public address, specified as"
    ));
    assert!(usage.contains("`/etc/foundationdb/fdb.cluster'."));
    assert!(usage.contains("  --dev-help\n"));
    assert!(!usage.contains("--build-flags"));
}

#[test]
fn developers_see_more() {
    let usage = shown(Audience::Developers);
    assert!(usage.contains("  --build-flags  Print build information and exit.\n"));
    assert!(usage.contains("The 'kvfiledump' role"));
    assert!(!usage.contains("--dev-help"));
}
