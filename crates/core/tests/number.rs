use crustacean_core::number::General;

#[test]
fn a_brief_number_has_six_significant_digits() {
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
        (f64::NEG_INFINITY, "-inf"),
        (f64::NAN, "nan"),
    ];
    let shown = written.map(|(number, _)| General::brief(number).to_string());
    assert_eq!(shown, written.map(|(_, text)| text));
}

#[test]
fn an_exact_number_has_seventeen_significant_digits() {
    let written = [
        (-1.0, "-1"),
        (-0.1, "-0.10000000000000001"),
        (-2.5, "-2.5"),
        (-1e17, "-1e+17"),
        (-1e-5, "-1.0000000000000001e-05"),
        (-123_456.75, "-123456.75"),
    ];
    let shown = written.map(|(number, _)| General::exact(number).to_string());
    assert_eq!(shown, written.map(|(_, text)| text));
}
