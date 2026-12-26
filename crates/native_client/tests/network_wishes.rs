use crustacean_native_client::{
    network_wishes::{NetworkGrant, NetworkRight, Progress, Setup, Versions},
    own_wishes::Denial,
    wishes::Parameter,
};

const START: Progress = Progress {
    versions: Versions::Many,
    setup: Setup::Ahead,
};

fn asked(
    option: i32,
    value: Option<&[u8]>,
    progress: Progress,
) -> Result<(NetworkRight, i64), Denial> {
    NetworkGrant::asked(option, Parameter(value), progress)
        .map(|granted| (granted.right, granted.amount))
}

#[test]
fn a_flag_takes_no_value() {
    let granted = Ok((NetworkRight::RefuseLocalClient, 0));
    assert_eq!(asked(64, None, START), granted);
    assert_eq!(asked(64, Some(b""), START), granted);
    assert_eq!(asked(64, Some(b"x"), START), Err(Denial::BadValue));
}

#[test]
fn a_path_is_given_and_not_empty() {
    let granted = Ok((NetworkRight::AddLibrary, 0));
    assert_eq!(asked(62, Some(b"lib"), START), granted);
    assert_eq!(asked(62, Some(b""), START), Err(Denial::BadValue));
    assert_eq!(asked(62, None, START), Err(Denial::BadValue));
}

#[test]
fn a_trace_name_may_be_empty_but_not_missing() {
    let granted = Ok((NetworkRight::NameTraces, 0));
    assert_eq!(asked(36, Some(b""), START), granted);
    assert_eq!(asked(36, None, START), Err(Denial::BadValue));
}

#[test]
fn threads_are_chosen_before_the_setup() {
    let number = 4_i64.to_le_bytes();
    let begun = Progress {
        setup: Setup::Begun,
        ..START
    };
    assert_eq!(
        asked(65, Some(&number), START),
        Ok((NetworkRight::UseThreads, 4))
    );
    assert_eq!(asked(65, Some(&[0; 8]), START), Err(Denial::BadValue));
    assert_eq!(asked(65, Some(&number), begun), Err(Denial::AlreadyUsed));
    assert_eq!(asked(65, None, begun), Err(Denial::BadValue));
}

#[test]
fn many_versions_cannot_be_kept_once_there_is_one() {
    let one = Progress {
        versions: Versions::One,
        ..START
    };
    let granted = Ok((NetworkRight::RefuseOneVersion, 0));
    assert_eq!(asked(72, None, START), granted);
    assert_eq!(asked(72, None, one), Err(Denial::AlreadyUsed));
}

#[test]
fn other_options_go_to_the_clients() {
    let granted = Ok((NetworkRight::Forward, 0));
    assert_eq!(asked(30, Some(b"x"), START), granted);
}
