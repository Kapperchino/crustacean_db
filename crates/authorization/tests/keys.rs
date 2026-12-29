use std::cell::RefCell;

use crustacean_authorization::keys::{Key, KeySet, Refused, Registrar, Visibility};
use crustacean_runtime::event::{Event, Value};

const CURVED: &str = r#""kty":"EC","alg":"ES256","crv":"P-256","x":"dljvKa6QTsOFvGJTl8Gy4hA4n34VjDnKpJ16PduLME8","y":"vKSdOWaX3_HHIHdARGRYKvgDP7FC5cEzX8xbWUfCPsY""#;
const CURVED_SECRET: &str = r#""d":"bFSMzcOS1CCn7LVu3WhwiR5KxtRYihs2D2-2HOd9SXE""#;
const CURVED_PUBLIC_KEY: &str = "3059301306072a8648ce3d020106082a8648ce3d030107034200047658ef29ae904ec385bc625397c1b2e210\
    389f7e158c39caa49d7a3ddb8b304fbca49d396697dff1c72077404464582af8033fb142e5c1335fcc5b5947\
    c23ec6";
const CURVED_SECRET_KEY: &str = "307702010104206c548ccdc392d420a7ecb56edd6870891e4ac6d4588a1b360f6fb61ce77d4971a00a06082a\
    8648ce3d030107a144034200047658ef29ae904ec385bc625397c1b2e210389f7e158c39caa49d7a3ddb8b30\
    4fbca49d396697dff1c72077404464582af8033fb142e5c1335fcc5b5947c23ec6";
const FACTORED: &str = "\"kty\":\"RSA\",\"alg\":\"RS256\",\"e\":\"AQAB\",\"n\":\"oVvJdBIGlhCpurK4xfrRYk4gxqfxVH2R5O2ptb-El0bc_GbEcuAYP5vUNjJKnCax9MG2YKgAZrtr5ROKf8p9X8zu\
    fAuw9NckOmy3wtnf5Nd3L0h63t12QUQKea6dIgM-ThpEn5xfYNMCnfXa4Gh8dtSoN12Mo2_PEFB4-r7aZsM\"";
const FACTORED_SECRETS: [(&str, &str); 6] = [
    (
        "d",
        "FcPTwJxN1yAYRN6mnc3fQGtZcHJm0wa9DywfoCxdLiqY1FLoXLZtjubuEQFnnvh5OJKIjzEaHMFbJGMmY2Zk0rhz\
    cqkJfDwXjkVgwH5eotqDAsmvXsNe3rSe180AeyvYaHcAQ3nQyprZ08TkNeMFXmjzPfTn2vjB71CL0dYN6wE",
    ),
    (
        "p",
        "zpv2BjAMVCBDPKqqE-rckqi2SYSB0zjQ-N--khe9fkvakERS_FgdV2Mi75FHxnwfPuBGjUY4tA8LytWzzv08Mw",
    ),
    (
        "q",
        "x-6U81Aan6IhcPK_X1nGcKehK9g7mXuy6iqaVYE3rlAnkSl3MWVtT3n9QzfolSo71TY_z2lnPZPEC3Ro8FWbMQ",
    ),
    (
        "dp",
        "XSBnUHqv0-uG4v16E-g069Yn9BNKAU8Gwmb3mxogS6EdLxHc5elBsHX69UjitVCVNN4abutL-70cb5zLo2z5iQ",
    ),
    (
        "dq",
        "eQOb_Lobo0wLWcZUt24rgryz_UngqUIKRVqMF_0iqsuxZ1fl4Ww3Acgg17LbgI4TsTYo4W43Izpxi01mxzHJwQ",
    ),
    (
        "qi",
        "qy5cuXL0LhZDBdsp9AfnwP3F8CAGiUNeAmhpQA8xImSRJ_ilB8IdVijz51TpPKx3xSvOQ97d1Q2FZ51Y7uuydQ",
    ),
];
const FACTORED_PUBLIC_KEY: &str = "30819f300d06092a864886f70d010101050003818d0030818902818100a15bc97412069610a9bab2b8c5fad1\
    624e20c6a7f1547d91e4eda9b5bf849746dcfc66c472e0183f9bd436324a9c26b1f4c1b660a80066bb6be513\
    8a7fca7d5fccee7c0bb0f4d7243a6cb7c2d9dfe4d7772f487adedd7641440a79ae9d22033e4e1a449f9c5f60\
    d3029df5dae0687c76d4a8375d8ca36fcf105078fabeda66c30203010001";
const FACTORED_SECRET_KEY: &str = "3082025c02010002818100a15bc97412069610a9bab2b8c5fad1624e20c6a7f1547d91e4eda9b5bf849746dc\
    fc66c472e0183f9bd436324a9c26b1f4c1b660a80066bb6be5138a7fca7d5fccee7c0bb0f4d7243a6cb7c2d9\
    dfe4d7772f487adedd7641440a79ae9d22033e4e1a449f9c5f60d3029df5dae0687c76d4a8375d8ca36fcf10\
    5078fabeda66c3020301000102818015c3d3c09c4dd7201844dea69dcddf406b59707266d306bd0f2c1fa02c\
    5d2e2a98d452e85cb66d8ee6ee1101679ef8793892888f311a1cc15b246326636664d2b87372a9097c3c178e\
    4560c07e5ea2da8302c9af5ec35edeb49ed7cd007b2bd86877004379d0ca9ad9d3c4e435e3055e68f33df4e7\
    daf8c1ef508bd1d60deb01024100ce9bf606300c5420433caaaa13eadc92a8b6498481d338d0f8dfbe9217bd\
    7e4bda904452fc581d576322ef9147c67c1f3ee0468d4638b40f0bcad5b3cefd3c33024100c7ee94f3501a9f\
    a22170f2bf5f59c670a7a12bd83b997bb2ea2a9a558137ae502791297731656d4f79fd4337e8952a3bd5363f\
    cf69673d93c40b7468f0559b3102405d2067507aafd3eb86e2fd7a13e834ebd627f4134a014f06c266f79b1a\
    204ba11d2f11dce5e941b075faf548e2b5509534de1a6eeb4bfbbd1c6f9ccba36cf989024079039bfcba1ba3\
    4c0b59c654b76e2b82bcb3fd49e0a9420a455a8c17fd22aacbb16757e5e16c3701c820d7b2db808e13b13628\
    e16e37233a718b4d66c731c9c1024100ab2e5cb972f42e164305db29f407e7c0fdc5f0200689435e02686940\
    0f3122649127f8a507c21d5628f3e754e93cac77c52bce43deddd50d85679d58eeebb275";

#[derive(Default)]
struct Office {
    events: RefCell<Vec<Event>>,
    objection: Option<&'static str>,
}

impl Registrar for Office {
    fn report(&self, event: Event) {
        self.events.borrow_mut().push(event);
    }

    fn check(&self, _: &Key) -> Result<(), String> {
        self.objection
            .map_or(Ok(()), |objection| Err(objection.to_string()))
    }
}

impl Office {
    fn complaints(&self) -> Vec<String> {
        let events = self.events.borrow();
        let described = events.iter().map(|event| {
            let details = event.details.iter().map(|detail| match &detail.value {
                Value::Text(text) => String::from_utf8_lossy(text).into_owned(),
                Value::Number(number) => number.to_string(),
                Value::Real(number) => number.to_string(),
            });
            let kind = event.kind.to_string_lossy().into_owned();
            [vec![kind], details.collect()].concat().join("|")
        });
        described.collect()
    }
}

fn hexadecimal(contents: &[u8]) -> String {
    contents.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn named(name: &str, members: &str) -> String {
    format!(r#"{{"kid":"{name}",{members}}}"#)
}

fn set_of(keys: &[String]) -> String {
    format!(r#"{{"keys":[{}]}}"#, keys.join(","))
}

fn only_key(members: &str) -> (Visibility, String) {
    let text = set_of(&[named("only", members)]);
    let set = KeySet::read(text.as_bytes(), &[], &Office::default()).expect("a sound set");
    let keys: Vec<_> = set.iter().collect();
    match keys[..] {
        [(name, key)] if name == b"only" => (key.visibility, hexadecimal(&key.encoded)),
        _ => panic!("one key is expected"),
    }
}

fn complaint(text: &str, uses: &[&[u8]]) -> String {
    let office = Office::default();
    assert_eq!(KeySet::read(text.as_bytes(), uses, &office), Err(Refused));
    office.complaints().join("\n")
}

fn factored_with(secrets: &[(&str, &str)]) -> String {
    let secrets = secrets
        .iter()
        .map(|(name, code)| format!(r#","{name}":"{code}""#));
    secrets.fold(FACTORED.to_string(), |members, secret| members + &secret)
}

#[test]
fn keys_are_encoded_like_openssl_encodes_them() {
    let curved = only_key(CURVED);
    assert_eq!(curved, (Visibility::Public, CURVED_PUBLIC_KEY.to_string()));
    let curved = only_key(&format!("{CURVED},{CURVED_SECRET}"));
    assert_eq!(curved, (Visibility::Secret, CURVED_SECRET_KEY.to_string()));
    let factored = only_key(FACTORED);
    let expected = (Visibility::Public, FACTORED_PUBLIC_KEY.to_string());
    assert_eq!(factored, expected);
    let factored = only_key(&factored_with(&FACTORED_SECRETS));
    let expected = (Visibility::Secret, FACTORED_SECRET_KEY.to_string());
    assert_eq!(factored, expected);
}

#[test]
fn an_empty_set_is_sound() {
    let set = KeySet::read(br#"{"keys":[]}"#, &[], &Office::default());
    assert_eq!(set, Ok(KeySet::default()));
}

#[test]
fn unsound_sets_are_refused_with_the_original_reports() {
    let alone = |members: &str| set_of(&[named("k", members)]);
    let cases = [
        (
            "{\"keys\":[}".to_string(),
            "JsonWebKeySetParseError|ParseError|Invalid value.|9",
        ),
        (
            "[]".to_string(),
            "JsonWebKeySetParseError|JWKS must be an object and have 'keys' array member",
        ),
        (
            "{\"keys\":[1]}".to_string(),
            "JsonWebKeySetParseError|element of 'keys' array must be an object",
        ),
        (
            "{\"keys\":[{\"kid\":\"k\"}]}".to_string(),
            "JsonWebKeyParseError|Missing required member|0|kty",
        ),
        (
            alone(r#""kty":1"#),
            "JsonWebKeyParseError|Expected member is not a string|0|kty",
        ),
        (
            alone(r#""kty":"oct""#),
            "JsonWebKeyParseError|Unsupported key type|0|oct",
        ),
        (
            alone(r#""kty":"EC","alg":"ES384""#),
            "JsonWebKeyParseError|Unsupported EC algorithm|0|ES384",
        ),
        (
            alone(r#""kty":"EC","alg":"ES256","crv":"P-384""#),
            "JsonWebKeyParseError|Unsupported EC curve|0|P-384",
        ),
        (
            alone(r#""kty":"RSA","alg":"RS512""#),
            "JsonWebKeyParseError|Unsupported RSA algorithm|0|RS512",
        ),
        (
            alone(r#""kty":"RSA","alg":"RS256","n":"AQ","e":"A#""#),
            "JsonWebKeyParseError|Base64URL decoding for parameter failed|0|RSA|e",
        ),
        (
            alone(&factored_with(&FACTORED_SECRETS[..2])),
            "JsonWebKeyParseError|Private key arguments partially exist|0|4",
        ),
        (
            set_of(&[named("k", CURVED), named("k", CURVED)]),
            "JsonWebKeyParseError|Duplicate key name|1|k",
        ),
    ];
    cases
        .iter()
        .for_each(|(text, expected)| assert_eq!(complaint(text, &[]), *expected));
}

#[test]
fn a_use_must_be_allowed_when_uses_are_limited() {
    let text = set_of(&[named("k", &format!(r#""use":"enc",{CURVED}"#))]);
    let sound = |uses: &[&[u8]]| KeySet::read(text.as_bytes(), uses, &Office::default()).is_ok();
    assert!(sound(&[]) && sound(&[b"sig", b"enc"]));
    let expected = "JsonWebKeyParseError|Illegal optional 'use' member found|0|enc";
    assert_eq!(complaint(&text, &[b"sig"]), expected);
}

#[test]
fn a_key_that_openssl_refuses_is_refused() {
    let office = Office {
        objection: Some("point is not on curve"),
        ..Office::default()
    };
    let text = set_of(&[named("k", CURVED)]);
    assert_eq!(KeySet::read(text.as_bytes(), &[], &office), Err(Refused));
    let expected = "JsonWebKeyParseError|EC_POINT_set_affine_coordinates()|0|point is not on curve";
    assert_eq!(office.complaints(), [expected]);
}
