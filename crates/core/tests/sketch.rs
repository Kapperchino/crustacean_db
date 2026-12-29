use crustacean_core::sketch::Sketch;

#[test]
fn percentiles_stay_within_the_promised_error() {
    let mut sketch = Sketch::accurate_to(0.005);
    (1..=10_000).for_each(|sample| sketch.add(f64::from(sample) / 1_000.0));
    for percent in [0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 0.999] {
        let exact = (percent * 9_999.0_f64).floor() / 1_000.0 + 0.001;
        let error = (sketch.percentile(percent) - exact).abs() / exact;
        assert!(error <= 0.0051, "{percent}: {error}");
    }
    assert_eq!(sketch.population(), 10_000);
    assert_eq!((sketch.least(), sketch.greatest()), (0.001, 10.0));
    assert!((sketch.mean() - 5.0005).abs() < 1e-9);
}

#[test]
fn zeros_and_an_empty_sketch_are_zero() {
    let mut sketch = Sketch::accurate_to(0.1);
    assert_eq!((sketch.median(), sketch.mean()), (0.0, 0.0));
    (0..3).for_each(|_| sketch.add(0.0));
    sketch.add(8.0);
    assert_eq!(sketch.percentile(0.5), 0.0);
    assert!((sketch.percentile(1.0) - 8.0).abs() <= 0.8);
    sketch.clear();
    assert_eq!(sketch.population(), 0);
}
