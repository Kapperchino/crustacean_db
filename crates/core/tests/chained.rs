use std::collections::HashMap;

use crustacean_core::chained::ChainedMap;

const ORDER_AFTER_41_STEPS: [i64; 31] = [
    -794301, -1191940, 207, -629188, -826542, -780623, -1003379, 754, -860737, 1369, 758, -651659,
    867, 1196, -396662, 889, -453328, 790, 1451, -448443, 385, -1013149, -875392, 681, 556, 1232,
    -526603, -9770, -1231020, -496316, -693670,
];
const DIGEST: u64 = 14_251_681_746_786_950_516;

struct Dice(u32);

impl Dice {
    fn roll(&mut self) -> i64 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        i64::from(self.0 >> 12)
    }
}

fn digested(digest: u64, map: &ChainedMap<i64, u64>) -> u64 {
    map.iter().fold(digest, |digest, (key, value)| {
        (digest ^ *key as u64 ^ (value << 40)).wrapping_mul(0x100_0000_01b3)
    })
}

#[test]
fn iteration_follows_the_standard_cpp_hash_table() {
    let mut dice = Dice(7);
    let mut map = ChainedMap::default();
    let mut model = HashMap::new();
    let mut digest = 0xcbf2_9ce4_8422_2325;
    (0..6000_u64).for_each(|step| {
        let roll = dice.roll();
        let sign = if roll & 8 == 0 { -977 } else { 1 };
        let key = (dice.roll() % 1500) * sign;
        let erasing = if step / 2000 == 1 { 5 } else { 2 };
        match roll % 8 < erasing {
            true => assert_eq!(map.remove(&key), model.remove(&key)),
            false => assert_eq!(map.insert(key, step), model.insert(key, step)),
        }
        assert_eq!(map.get(&key), model.get(&key));
        if step % 50 == 0 {
            digest = digested(digest, &map);
        }
        if step == 40 {
            assert!(map.keys().eq(&ORDER_AFTER_41_STEPS));
        }
    });
    assert_eq!((map.len(), digest), (model.len(), DIGEST));
}
