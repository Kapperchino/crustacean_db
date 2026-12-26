use crustacean_encryption::json::{Json, Spelling};

#[test]
fn nested_documents_are_indented() {
    let document = Json::object([
        ("empty", Json::Array(Vec::new())),
        (
            "rows",
            Json::Array(vec![Json::Real(0.1), Json::Text(b"\xff\"".to_vec())]),
        ),
    ]);
    let wanted = "{\n    \"empty\" : [\n    ],\n    \"rows\" : [\n        0.10000000000000001,\n        \
                  \"\\u00FF\\\"\"\n    ]\n}";
    let shown = document.pretty(Spelling::Bytes);
    assert_eq!(String::from_utf8_lossy(&shown), wanted);
}
