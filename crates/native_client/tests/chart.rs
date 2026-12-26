use bytes::Bytes;
use crustacean_bench::dice::Dice;
use crustacean_native_client::chart::{Chart, Direction, END, Order, Prefix, Side, Stretch};

type Row = (Bytes, Option<u64>);

struct Model(Vec<Row>);

fn key(dice: &Dice) -> Bytes {
    const LETTERS: [&[u8]; 9] = [b"", b"a", b"b", b"ba", b"c", b"d", b"e", b"f", b"\xff\xff"];
    Bytes::from_static(LETTERS[dice.below(9) as usize])
}

fn place(dice: &Dice) -> Option<u64> {
    Some(dice.below(4)).filter(|place| *place > 0)
}

impl Model {
    fn lower_bound(&self, key: &Bytes) -> usize {
        self.0.iter().take_while(|(name, _)| name < key).count()
    }

    fn insert(&mut self, begin: &Bytes, end: &Bytes, value: Option<u64>) {
        if begin < end {
            let first = self.lower_bound(begin);
            let last = self.lower_bound(end);
            let differs = self.0[last].0 != *end && value != self.0[last - 1].1;
            let closing = (*end != END && differs).then(|| (end.clone(), self.0[last - 1].1));
            let absorbs = *end != END
                && closing.is_none()
                && self.0[last].1 == value
                && self.0[last].0 != END;
            let opening =
                (begin.is_empty() || self.0[first - 1].1 != value).then(|| (begin.clone(), value));
            self.0.splice(
                first..last + usize::from(absorbs),
                opening.into_iter().chain(closing),
            );
        }
    }

    fn containing(&self, key: &Bytes) -> usize {
        self.0.iter().take_while(|(name, _)| name <= key).count() - 1
    }

    fn stretches(&self) -> Vec<Stretch<u64>> {
        let rows = self.0.windows(2);
        rows.map(|pair| Stretch {
            begin: pair[0].0.clone(),
            end: pair[1].0.clone(),
            place: pair[0].1,
        })
        .collect()
    }
}

fn stretches(chart: &Chart<u64>) -> Vec<Stretch<u64>> {
    (0..chart.len()).map(|index| chart.stretch(index)).collect()
}

#[test]
fn charts_follow_the_coalescing_rules_of_the_original() {
    let dice = Dice::seeded(7);
    (0..300).for_each(|_| {
        let mut chart = Chart::default();
        let mut model = Model(vec![(Bytes::new(), None), (END, None)]);
        (0..60).for_each(|_| {
            let (first, second) = (key(&dice), key(&dice));
            let (begin, end) = (first.clone().min(second.clone()), first.max(second));
            match dice.below(5) {
                0 => {
                    let index = model.containing(&begin).min(model.0.len() - 2);
                    model.0[index].1 = None;
                    chart.forget(&model.0[index].0, Side::Containing);
                }
                1 if begin < end => {
                    let from = model.0[model.containing(&begin)].0.clone();
                    let to = model.0[model.lower_bound(&end)].0.clone();
                    model.insert(&from, &to, None);
                    chart.forget_between(&begin, &end);
                }
                2 => {
                    let index = dice.below(chart.len() as u64) as usize;
                    let evicted = model.stretches().swap_remove(index);
                    model.insert(&evicted.begin, &evicted.end, None);
                    chart.evict(index);
                }
                _ => {
                    let place = place(&dice);
                    model.insert(&begin, &end, place);
                    chart.insert(&begin, &end, place);
                }
            }
            assert_eq!(stretches(&chart), model.stretches());
        });
    });
}

#[test]
fn ranges_are_found_from_either_end_unless_one_is_missing() {
    let text = |text: &'static str| Bytes::from_static(text.as_bytes());
    let mut chart = Chart::default();
    chart.insert(&text("a"), &text("c"), Some(1));
    chart.insert(&text("c"), &text("e"), Some(2));
    let found = |begin, end, direction, limit| {
        let order = Order { direction, limit };
        let located = chart.between(&text(begin), &text(end), order)?;
        Some(located.iter().map(|found| found.place).collect::<Vec<_>>())
    };
    assert_eq!(found("b", "d", Direction::Forward, 9), Some(vec![1, 2]));
    assert_eq!(found("b", "d", Direction::Backward, 9), Some(vec![2, 1]));
    assert_eq!(found("b", "d", Direction::Backward, 1), Some(vec![2]));
    assert_eq!(found("b", "c", Direction::Forward, 9), Some(vec![1]));
    assert_eq!(found("b", "f", Direction::Forward, 9), None);
    assert_eq!(found("b", "f", Direction::Forward, 2), Some(vec![1, 2]));
}

#[test]
fn prefixes_are_taken_off_or_replaced_by_the_whole_space() {
    let prefix = Prefix(Bytes::from_static(b"t"));
    let mut chart = Chart::default();
    chart.insert(
        &Bytes::from_static(b"tb"),
        &Bytes::from_static(b"x"),
        Some(1),
    );
    let order = Order {
        direction: Direction::Forward,
        limit: 1,
    };
    let absolute = prefix.absolute(&Bytes::from_static(b"c"));
    let found = chart.between(&absolute, &Bytes::from_static(b"z"), order);
    let relative = prefix.relative(found.unwrap().remove(0));
    assert_eq!(relative.begin, "c");
    assert_eq!(relative.end, END);
}
