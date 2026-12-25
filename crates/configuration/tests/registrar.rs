use bytes::Bytes;
use crustacean_configuration::{
    archive::Enrolment,
    registrar::{Gate, Registrar, Welcome},
};

const REGISTERED: Enrolment = Enrolment::Registered;
const UNREGISTERED: Enrolment = Enrolment::Unregistered;

fn address(member: usize) -> Bytes {
    Bytes::from(format!("1.0.0.{member}:1"))
}

fn after(members: usize, arrivals: &[(usize, Enrolment)]) -> Registrar {
    let mut registrar = Registrar::new(members);
    arrivals
        .iter()
        .for_each(|(member, enrolment)| registrar.admit(&address(*member), *enrolment));
    registrar
}

fn strangers(registrar: &Registrar, members: usize) -> usize {
    (0..members)
        .filter(|member| registrar.is_stranger(&address(*member)))
        .count()
}

#[test]
fn a_new_cluster_opens_once_a_majority_arrived() {
    let first = after(3, &[(0, UNREGISTERED)]);
    assert_eq!(first.gate(), Gate::Shut);
    let second = after(3, &[(0, UNREGISTERED), (1, UNREGISTERED)]);
    assert_eq!(second.gate(), Gate::Open);
    assert!(!second.is_established());
}

#[test]
fn strangers_wait_behind_registered_nodes() {
    let registrar = after(5, &[(0, REGISTERED), (1, UNREGISTERED), (2, UNREGISTERED)]);
    assert_eq!(registrar.gate(), Gate::Shut);
    assert_eq!(registrar.welcome(), Welcome::Withdrawn);
    assert_eq!(strangers(&registrar, 5), 0);
}

#[test]
fn a_minority_of_strangers_completes_a_quorum_when_nobody_else_can() {
    let known = [(0, REGISTERED), (1, REGISTERED)];
    let registrar = after(
        5,
        &[&known[..], &[(2, UNREGISTERED), (3, UNREGISTERED)]].concat(),
    );
    assert_eq!(strangers(&registrar, 5), 0);
    let mut registrar = registrar;
    registrar.admit(&address(4), UNREGISTERED);
    assert!(registrar.is_stranger(&address(4)));
    assert_eq!(registrar.gate(), Gate::Open);
}

#[test]
fn the_gate_shuts_again_when_an_active_stranger_leaves() {
    let mut registrar = after(3, &[(0, UNREGISTERED), (1, UNREGISTERED)]);
    registrar.depart(&address(0));
    assert_eq!(registrar.gate(), Gate::Shut);
    assert_eq!(registrar.welcome(), Welcome::Extended);
    registrar.admit(&address(0), UNREGISTERED);
    assert_eq!(registrar.gate(), Gate::Open);
}

#[test]
fn up_to_date_readers_open_the_gate_for_everyone() {
    let mut registrar = after(3, &[(0, REGISTERED), (1, UNREGISTERED)]);
    assert_eq!(registrar.gate(), Gate::Shut);
    registrar.recognise(vec![address(0), address(2)]);
    assert_eq!(registrar.gate(), Gate::Open);
    assert_eq!(registrar.welcome(), Welcome::Withdrawn);
}

fn permutations(members: usize) -> Vec<Vec<usize>> {
    (0..members).fold(vec![Vec::new()], |orders, member| {
        orders
            .iter()
            .flat_map(|order| {
                (0..=order.len()).map(move |place| {
                    let mut longer = order.clone();
                    longer.insert(place, member);
                    longer
                })
            })
            .collect()
    })
}

#[test]
fn strangers_stay_a_minority_in_every_order_that_starts_with_a_registered_node() {
    let members = 5;
    permutations(members).iter().for_each(|order| {
        (0..1_u32 << members)
            .filter(|known| known >> order[0] & 1 == 1)
            .for_each(|known| {
                let arrivals: Vec<(usize, Enrolment)> = order
                    .iter()
                    .map(|member| match known >> member & 1 {
                        1 => (*member, REGISTERED),
                        _ => (*member, UNREGISTERED),
                    })
                    .collect();
                let registrar = after(members, &arrivals);
                let admitted = strangers(&registrar, members);
                assert!(admitted <= members / 2, "{arrivals:?}");
                let active = (0..members)
                    .filter(|member| registrar.is_active(&address(*member)))
                    .count();
                let is_quorum = active > members / 2;
                assert!(registrar.gate() == Gate::Shut || is_quorum && admitted > 0);
            });
    });
}
