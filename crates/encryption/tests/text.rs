use crustacean_encryption::text::general;

#[test]
fn real_numbers_are_written_with_six_significant_digits() {
    let written = [
        (0.0, "0"),
        (1.5, "1.5"),
        (0.1 + 0.2, "0.3"),
        (123_456.0, "123456"),
        (1_234_567.0, "1.23457e+06"),
        (999_999.9, "1e+06"),
        (0.000_1, "0.0001"),
        (0.000_012_345_67, "1.23457e-05"),
        (-2.5e120, "-2.5e+120"),
        (f64::INFINITY, "inf"),
        (f64::NAN, "nan"),
    ];
    written
        .into_iter()
        .for_each(|(number, text)| assert_eq!(general(number), text));
}
