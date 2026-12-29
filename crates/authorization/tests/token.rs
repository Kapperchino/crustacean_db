use crustacean_authorization::{
    token::{Algorithm, Token, Unreadable},
    transcript::Dialect,
};

const HEADER: &str = r#"{"typ":"JWT","alg":"ES256","kid":"keyId"}"#;

fn coded(header: &str, payload: &str) -> String {
    [header, payload, "signature"]
        .map(|part| Dialect::Link.encode(part.as_bytes()))
        .join(".")
}

fn flaw(header: &str, payload: &str) -> String {
    let text = coded(header, payload);
    match Token::read(text.as_bytes()) {
        Ok(signed) => panic!("{:?} is flawed", signed.token),
        Err(Unreadable { flaw, input }) => {
            let input = input.expect("the input is recognized");
            assert!(text.as_bytes().starts_with(input));
            flaw.into_owned()
        }
    }
}

fn sample() -> Token {
    Token {
        algorithm: Algorithm::Curved,
        key: b"keyId".to_vec(),
        issuer: Some(b"issuer".to_vec()),
        subject: Some(b"subject".to_vec()),
        audience: Some(vec![b"aud1".to_vec(), b"aud2".to_vec(), b"aud3".to_vec()]),
        issued: Some(123),
        expires: Some(456),
        starts: Some(789),
        id: Some(b"tokenId".to_vec()),
        tenants: Some(vec![0x1, 0xabcdefabcdef]),
        signature: b"signature".to_vec(),
    }
}

#[test]
fn a_token_is_read_whole() {
    let payload = r#"{"iss":"issuer","sub":"subject","aud":["aud1","aud2","aud3"],
        "iat":123,"exp":456.75,"nbf":789,"jti":"tokenId",
        "tenants":["AAAAAAAAAAE=","AACrze+rze8="]}"#;
    let text = coded(HEADER, payload);
    let signed = Token::read(text.as_bytes()).expect("a sound token");
    assert_eq!(signed.token, sample());
    let input = text.rsplit_once('.').map(|(input, _)| input.as_bytes());
    assert_eq!(Some(signed.input), input);
}

#[test]
fn absent_members_stay_absent() {
    let text = coded(HEADER, r#"{"aud":"alone"}"#);
    let token = Token::read(text.as_bytes()).expect("a sound token").token;
    assert_eq!(token.audience, Some(vec![b"alone".to_vec()]));
    assert_eq!(token.described(), b"alg=ES256 kid=keyId aud=[alone]");
}

#[test]
fn a_token_is_described_like_upstream_describes_it() {
    let expected = "alg=ES256 kid=keyId iss=issuer sub=subject aud=[aud1,aud2,aud3] \
        iat=123 exp=456 nbf=789 jti=tokenId tenants=[0x1,0xabcdefabcdef]";
    assert_eq!(sample().described(), expected.as_bytes());
    let negative = Token {
        tenants: Some(vec![-1]),
        ..sample()
    };
    assert!(negative.described().ends_with(b" tenants=[-0x1]"));
}

#[test]
fn text_without_three_parts_is_no_token() {
    ["", "1111.22", "..", "a..c", ".b.c"]
        .iter()
        .for_each(|text| {
            let expected = Unreadable {
                flaw: "Token does not follow header.payload.signature structure".into(),
                input: None,
            };
            assert_eq!(Token::read(text.as_bytes()), Err(expected));
        });
}

#[test]
fn flaws_are_named() {
    let header = |members: &str| flaw(members, "{}");
    let payload = |members: &str| flaw(HEADER, members);
    assert_eq!(header("{"), "Failed to parse header as JSON");
    assert_eq!(header("[]"), "Header is not a JSON object");
    assert_eq!(header("{}"), "No 'typ' field");
    assert_eq!(header(r#"{"typ":"JWT"}"#), "No 'alg' field");
    assert_eq!(header(r#"{"typ":"JWT","alg":"X"}"#), "No 'kid' field");
    let wrong_kind = r#"{"typ":"JWS","alg":"X","kid":""}"#;
    assert_eq!(header(wrong_kind), "'typ' is not 'JWT'");
    let unknown = r#"{"typ":"JWT","alg":"X","kid":""}"#;
    assert_eq!(header(unknown), "Unsupported algorithm");
    assert_eq!(payload("}"), "Token payload part is not valid JSON");
    assert_eq!(payload("1"), "Token payload is not a JSON object");
    assert_eq!(payload(r#"{"iss":1}"#), "'iss' is not a string");
    assert_eq!(payload(r#"{"exp":"1"}"#), "'exp' is not a number");
    let negative = payload(r#"{"nbf":-1}"#);
    assert_eq!(negative, "negative 'nbf' value is not allowed");
    assert_eq!(payload(r#"{"aud":1}"#), "'aud' is not an array or a string");
    let audience = payload(r#"{"aud":["a",1]}"#);
    assert_eq!(audience, "2th element of 'aud' is not a string");
    assert_eq!(payload(r#"{"tenants":""}"#), "'tenants' is not an array");
    let short = payload(r#"{"tenants":["AAAA"]}"#);
    let expected = "1th element of 'tenants' has an invalid bytewise length of 3";
    assert_eq!(short, expected);
    let illegal = payload(r#"{"tenants":["ABC#"]}"#);
    assert_eq!(illegal, "Failed to base64-decode 1th element of 'tenants'");
}

#[test]
fn unreadable_codes_are_named() {
    let flaw = |text: &str| {
        let unreadable = Token::read(text.as_bytes()).expect_err("unreadable");
        unreadable.flaw.into_owned()
    };
    let [header, payload] = [HEADER, "{}"].map(|part| Dialect::Link.encode(part.as_bytes()));
    assert_eq!(flaw("####.####.####"), "Failed to decode base64 header");
    let unreadable = flaw(&format!("{header}.#.AAAA"));
    assert_eq!(unreadable, "Failed to base64-decode payload part");
    let unreadable = flaw(&format!("{header}.{payload}.AA.AA"));
    assert_eq!(unreadable, "Failed to base64url-decode signature part");
}

#[test]
fn a_curved_signature_is_encoded_for_openssl() {
    let with = |signature: Vec<u8>| Token {
        signature,
        ..sample()
    };
    let signature = with(vec![0x00, 0x80, 0x00, 0x7f]).encoded_signature();
    assert_eq!(signature, [0x30, 7, 2, 2, 0, 0x80, 2, 1, 0x7f]);
    let factored = Token {
        algorithm: Algorithm::Factored,
        ..with(vec![1, 2, 3])
    };
    assert_eq!(factored.encoded_signature(), [1, 2, 3]);
}
