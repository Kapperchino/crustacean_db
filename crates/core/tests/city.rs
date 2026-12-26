use crustacean_core::city::scattered;

const SAVED: &str = include_str!("scattered.txt");

fn unspelled(digits: &str) -> Vec<u8> {
    (0..digits.len())
        .step_by(2)
        .map(|place| u8::from_str_radix(&digits[place..place + 2], 16).unwrap())
        .collect()
}

#[test]
fn texts_scatter_as_the_standard_cpp_library_scatters_them() {
    let lengths: Vec<usize> = SAVED
        .lines()
        .map(|line| {
            let (text, expected) = line.split_once(' ').unwrap();
            let text = unspelled(text);
            let expected = u64::from_str_radix(expected, 16).unwrap();
            assert_eq!(scattered(&text), expected, "{} bytes", text.len());
            text.len()
        })
        .collect();
    assert_eq!(lengths, (0..200).collect::<Vec<_>>());
}
