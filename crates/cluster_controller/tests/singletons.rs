mod bench;

use std::collections::BTreeSet;

use bench::{Bench, Site3, random_worker, scene, single_region, worker};
use crustacean_cluster_controller::{
    class::ProcessClass,
    configuration::Replication,
    locality::Label,
    policy::Policy,
    refusal::Refusal,
    scene::Scene,
    singletons::{Cabinet, Chair, Holder, Office},
    worker::{Candidacy, Health, Reach, Standing, Worker, WorkerId},
};
use crustacean_runtime::host::Setting;

const OFFICES: [Office; 6] = [
    Office::Ratekeeper,
    Office::DataDistributor,
    Office::ConsistencyScan,
    Office::BlobManager,
    Office::BlobMigrator,
    Office::EncryptKeyProxy,
];

fn stateless(count: usize) -> Vec<Worker<'static>> {
    let site = |zone| Site3 {
        data_center: 0,
        hall: 0,
        zone,
    };
    (0..count)
        .map(|index| worker(index, site(index), ProcessClass::Stateless))
        .collect()
}

fn stage(workers: Vec<Worker<'static>>) -> Scene<'static, Bench> {
    let bench = Bench::seeded(1, Setting::Simulated);
    let logs = Replication {
        required: 1,
        wanted: 1,
        policy: Policy::One,
    };
    scene(&bench, workers, single_region(logs))
}

fn seated(office: Office, process: Label<'static>) -> Chair<'static> {
    Chair {
        office,
        holder: Some(Holder {
            process,
            id: WorkerId([1, office as u64]),
        }),
        recruit: None,
    }
}

fn reshuffled(
    scene: &Scene<'static, Bench>,
    staff: &[usize],
    seats: &[usize],
) -> Result<Vec<Office>, Refusal> {
    let process = |index: usize| bench::worker_process(index);
    let chairs = OFFICES.iter().zip(seats);
    replaced(Cabinet {
        scene,
        staff: staff.iter().copied().map(process).collect(),
        chairs: chairs
            .map(|(office, seat)| seated(*office, process(*seat)))
            .collect(),
    })
}

fn replaced(cabinet: Cabinet<'_, 'static, Bench>) -> Result<Vec<Office>, Refusal> {
    let mut offices = Vec::new();
    cabinet.reshuffle(|office| offices.push(office))?;
    Ok(offices)
}

#[test]
fn well_spread_singletons_stay() {
    let scene = stage(stateless(8));
    assert_eq!(reshuffled(&scene, &[1], &[2, 3, 5]), Ok(vec![]));
}

#[test]
fn a_singleton_leaves_a_process_that_other_roles_use() {
    let scene = stage(stateless(8));
    assert_eq!(
        reshuffled(&scene, &[1], &[1, 3, 0]),
        Ok(vec![Office::Ratekeeper, Office::ConsistencyScan])
    );
}

#[test]
fn a_singleton_leaves_the_master_when_there_is_another_process() {
    let master = 4;
    let scene = stage(stateless(8));
    assert_eq!(
        reshuffled(&scene, &[1], &[2, master, 5]),
        Ok(vec![Office::DataDistributor])
    );
    let crowded = stage(stateless(2));
    assert_eq!(reshuffled(&crowded, &[], &[1, 1, 1]), Ok(vec![]));
}

#[test]
fn a_withdrawn_or_unfit_process_is_left() {
    let mut workers = stateless(9);
    workers[2].candidacy = Candidacy::Withdrawn;
    workers[2].standing = Standing::Excluded;
    workers[3].class = ProcessClass::Storage;
    let scene = stage(workers);
    assert_eq!(
        reshuffled(&scene, &[1], &[2, 3, 5]),
        Ok(vec![Office::Ratekeeper, Office::DataDistributor])
    );
    let excluded = |kind| scene.host.said(kind, c"Excluded");
    assert_eq!(excluded(c"CCHaltRK"), ["1"]);
    assert_eq!(excluded(c"CCHaltDD"), ["0"]);
}

#[test]
fn singletons_that_share_a_process_are_spread_one_at_a_time() {
    let scene = stage(stateless(9));
    assert_eq!(
        reshuffled(&scene, &[1], &[2, 2, 2]),
        Ok(vec![Office::Ratekeeper])
    );
    assert_eq!(
        reshuffled(&scene, &[1], &[2, 3, 3]),
        Ok(vec![Office::DataDistributor])
    );
}

#[test]
fn nothing_is_spread_while_a_singleton_is_unstable() {
    let scene = stage(stateless(9));
    let shared = bench::worker_process(2);
    let outcome = |ratekeeper: Chair<'static>, distributor: Label<'static>| {
        replaced(Cabinet {
            scene: &scene,
            staff: vec![bench::worker_process(1)],
            chairs: vec![
                ratekeeper,
                seated(Office::DataDistributor, distributor),
                seated(Office::ConsistencyScan, shared),
            ],
        })
    };
    let missing = Chair {
        holder: None,
        ..seated(Office::Ratekeeper, shared)
    };
    let replaced = Chair {
        recruit: Some(WorkerId([9, 9])),
        ..seated(Office::Ratekeeper, shared)
    };
    let gone = seated(Office::Ratekeeper, bench::worker_process(77));
    [missing, replaced, gone].into_iter().for_each(|chair| {
        assert_eq!(outcome(chair, shared), Ok(vec![]));
        assert_eq!(
            outcome(chair, bench::worker_process(1)),
            Ok(vec![Office::DataDistributor])
        );
    });
}

#[test]
fn without_a_steady_worker_there_is_no_answer() {
    let restarting = stateless(4).into_iter().map(|worker| Worker {
        reach: Reach::Restarting,
        ..worker
    });
    let scene = stage(restarting.collect());
    assert_eq!(
        reshuffled(&scene, &[], &[1, 1, 1]),
        Err(Refusal::NoMoreServers)
    );
}

#[test]
fn replacing_singletons_settles() {
    let settled = (0..300).filter(|seed| {
        let bench = Bench::seeded(*seed, Setting::Simulated);
        let count = 3 + bench.below(12);
        let workers: Vec<Worker> = (0..count)
            .map(|index| Worker {
                reach: Reach::Steady,
                standing: Standing::Welcome,
                health: Health::Sound,
                ..random_worker(&bench, index, 1)
            })
            .collect();
        let staff: Vec<usize> = (0..bench.below(4)).map(|_| bench.below(count)).collect();
        let scene = stage(workers);
        let free: BTreeSet<usize> = (1..count)
            .filter(|index| *index != count / 2 && !staff.contains(index))
            .collect();
        let calm = (0..count).any(|seat| {
            reshuffled(&scene, &staff, &[seat; 1]).is_ok_and(|offices| offices.is_empty())
        });
        assert!(calm || free.is_empty(), "seed {seed}");
        calm
    });
    assert!(settled.count() > 200);
}
