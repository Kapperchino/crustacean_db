use crustacean_ratekeeper::table::{Key, Table};

const EARLY_ORDER: [u64; 19] = [
    33, 32, 31, 36, 29, 25, 11, 23, 27, 13, 37, 9, 24, 10, 5, 2, 3, 4, 0,
];
const SURVIVORS: usize = 1328;
const DIGEST: u64 = 11_732_022_563_797_633_918;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Number(u64);

impl Key for Number {
    fn digest(&self) -> u64 {
        self.0
    }
}

struct Rolls(u32);

impl Rolls {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        u64::from(self.0 >> 16)
    }

    fn key(&mut self, step: u64) -> Number {
        let (high, low) = (self.next() << 16, self.next());
        let keys = match step < 3000 {
            true => 64,
            false => 4096,
        };
        Number(((high ^ low) % keys).wrapping_mul(0x9e37_79b9_7f4a_7c15))
    }
}

#[test]
fn entries_are_visited_in_the_order_of_the_standard_cpp_table() {
    let mut table = Table::<Number, u64>::default();
    let mut rolls = Rolls(7);
    let mut early = Vec::new();
    let mut digest = 0xcbf2_9ce4_8422_2325_u64;
    (0..6000_u64).for_each(|step| {
        let kind = rolls.next() % 8;
        let key = rolls.key(step);
        match kind {
            0..5 => {
                table.get_or_insert_with(&key, || step);
            }
            5..7 => {
                table.remove(&key);
            }
            _ if step.is_multiple_of(97) => table.retain(|_, value| !value.is_multiple_of(3)),
            _ => {}
        }
        if step.is_multiple_of(50) {
            digest = table
                .iter()
                .flat_map(|(key, value)| [key.0, *value])
                .fold(digest, |digest, item| {
                    (digest ^ item).wrapping_mul(0x100_0000_01b3)
                });
        }
        if step == 40 {
            early.extend(table.values().copied());
        }
    });
    assert_eq!(early, EARLY_ORDER);
    assert_eq!((table.len(), digest), (SURVIVORS, DIGEST));
    let order: Vec<u64> = table.values().copied().collect();
    let drained: Vec<u64> = table.drain().into_iter().map(|(_, value)| value).collect();
    assert_eq!(drained, order);
    assert!(table.is_empty());
}

#[test]
fn a_drained_table_keeps_its_buckets() {
    let mut table = Table::<Number, u64>::default();
    let fill = |table: &mut Table<Number, u64>, count: u64| {
        (0..count).for_each(|value| {
            let key = Number(value.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            table.get_or_insert_with(&key, || value);
        });
    };
    fill(&mut table, 40);
    assert_eq!(table.drain().len(), 40);
    fill(&mut table, 8);
    let order: Vec<u64> = table.values().copied().collect();
    assert_eq!(order, [7, 6, 5, 4, 3, 2, 1, 0]);
}
