use crustacean_core::key::KeyRange;

fn printable(text: &[u8]) -> String {
    text.iter()
        .map(|byte| match byte {
            b'\\' => "\\\\".to_owned(),
            b' '..=b'~' => char::from(*byte).to_string(),
            byte => format!("\\x{byte:02x}"),
        })
        .collect()
}

pub fn described(range: &KeyRange) -> String {
    let [begin, end] = [range.begin(), range.end()].map(|key| printable(key));
    format!("{{ begin={begin}  end={end} }}")
}
