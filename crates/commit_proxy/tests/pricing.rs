use crustacean_commit_proxy::{
    pricing::{Charge, ClearCharges, ClearCost, WritePrice},
    uid::Uid,
};

fn server(number: u64) -> Uid {
    Uid::new(number, number)
}

#[test]
fn a_transaction_expects_one_sample_per_sampled_cost() {
    let price = |transaction, write| WritePrice {
        transaction,
        write,
        sample: 100.0,
    };
    assert_eq!(price(1000.0, 50.0).odds(), 0.5);
    assert_eq!(price(40.0, 10.0).odds(), 0.25);
    let expected: f64 = (0..20).map(|_| price(1000.0, 50.0).odds()).sum();
    assert_eq!(expected, 10.0);
}

#[test]
fn a_write_shares_at_least_one_sample_between_its_servers() {
    let price = |write| WritePrice {
        transaction: 1000.0,
        write,
        sample: 100.0,
    };
    let costs = |write: f64| -> Vec<u64> {
        let servers = [server(1), server(2), server(3)];
        let charges = price(write).charges(&servers);
        charges.iter().map(|charge| charge.cost).collect()
    };
    assert_eq!(costs(10.0), [33, 33, 33]);
    assert_eq!(costs(301.0), [100, 100, 100]);
}

#[test]
fn a_clear_uses_one_cost_per_shard_it_reaches() {
    let costs =
        [(4, 10), (4, 20), (4, 30), (5, 40)].map(|(mutation, cost)| ClearCost { mutation, cost });
    let teams = [vec![server(1), server(2)], vec![server(2)]];
    let charges = ClearCharges::new(4, &costs, &teams);
    assert_eq!(charges.used, 2);
    assert_eq!(
        charges.charges,
        [(1, 10), (2, 10), (2, 20)].map(|(number, cost)| Charge {
            server: server(number),
            cost
        })
    );
    assert_eq!(ClearCharges::new(3, &costs, &teams).used, 0);
    let negative = [ClearCost {
        mutation: -1,
        cost: 10,
    }];
    assert_eq!(ClearCharges::new(0, &negative, &teams).used, 0);
}
