use crustacean_core::key::KeyRange;
use crustacean_runtime::event::Event;

pub const NOTHING: &str = "[no items]";

pub fn printable(text: &[u8]) -> String {
    text.iter()
        .map(|byte| match byte {
            b'\\' => "\\\\".to_owned(),
            b' '..=b'~' => char::from(*byte).to_string(),
            _ => format!("\\x{byte:02x}"),
        })
        .collect()
}

pub fn spell_range(keys: &KeyRange) -> String {
    format!(
        "{{ begin={}  end={} }}",
        printable(keys.begin()),
        printable(keys.end())
    )
}

pub fn spell_ranges(ranges: &[KeyRange]) -> String {
    match ranges {
        [] => NOTHING.to_owned(),
        _ => ranges.iter().map(spell_range).collect::<Vec<_>>().join(","),
    }
}

pub fn range_event(event: Event, keys: &KeyRange) -> Event {
    event
        .detail(c"KeyBegin", keys.begin())
        .detail(c"KeyEnd", keys.end())
}
