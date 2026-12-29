use crustacean_core::address::{Address, Contact};

fn contact(primary: &str, secondary: Option<&str>) -> Contact {
    let address = |text: &str| text.parse::<Address>().unwrap();
    Contact {
        primary: address(primary),
        secondary: secondary.map(address),
    }
}

#[test]
fn the_address_that_fits_the_own_side_comes_first() {
    let (plain, sealed) = ("10.0.0.1:1", "10.0.0.1:2:tls");
    let mixed = [contact(plain, Some(sealed)), contact(sealed, Some(plain))];
    let first = |own: Contact| mixed.map(|server| server.facing(&own).primary.to_string());
    assert_eq!(first(contact(plain, None)), [plain, plain]);
    assert_eq!(first(contact(sealed, None)), [sealed, sealed]);
    assert_eq!(first(contact(plain, Some(sealed))), [sealed, sealed]);
    let only = contact(sealed, None);
    assert_eq!(only.facing(&contact(plain, None)), only);
}
