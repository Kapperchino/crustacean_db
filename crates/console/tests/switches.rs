use bytes::Bytes;
use crustacean_console::switches::{Catalogue, Refusal, Switches};

fn chosen(name: &'static str, argument: Option<&'static str>) -> Result<Option<Bytes>, Refusal> {
    let argument = argument.map(Bytes::from);
    let chosen = Catalogue::default().choose(&Bytes::from(name), argument.as_ref())?;
    Ok(chosen.value)
}

#[test]
fn numbers_are_stored_as_eight_bytes() {
    let expected = Bytes::copy_from_slice(&(-5_i64).to_le_bytes());
    assert_eq!(chosen("RETRY_LIMIT", Some("-5")), Ok(Some(expected)));
    let refused = Refusal::NotANumber(Bytes::from("5x"));
    assert_eq!(chosen("RETRY_LIMIT", Some("5x")), Err(refused));
}

#[test]
fn a_parameter_must_be_given_exactly_when_it_is_expected() {
    assert_eq!(chosen("RETRY_LIMIT", None), Err(Refusal::Missing));
    assert_eq!(chosen("LOCK_AWARE", None), Ok(None));
    assert_eq!(chosen("LOCK_AWARE", Some("1")), Err(Refusal::Unexpected));
    let unknown = Refusal::Unknown(Bytes::from("lock_aware"));
    assert_eq!(chosen("lock_aware", None), Err(unknown));
}

#[test]
fn lists_what_is_enabled() {
    let catalogue = Catalogue::default();
    let mut switches = Switches::default();
    let names = [("TIMEOUT", Some(Bytes::from("1"))), ("LOCK_AWARE", None)];
    for (name, argument) in names {
        let chosen = catalogue.choose(&Bytes::from(name), argument.as_ref());
        switches.enable(chosen.expect("the option exists"));
    }
    assert_eq!(
        catalogue.listing(&switches),
        "LOCK_AWARE\nTIMEOUT: `\\x01\\x00\\x00\\x00\\x00\\x00\\x00\\x00'\n"
    );
    let known = catalogue.find(&Bytes::from("LOCK_AWARE"));
    switches.disable(known.expect("the option exists").code);
    assert!(!switches.is_empty());
}
