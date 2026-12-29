mod town;

use std::{
    thread,
    time::{Duration, Instant},
};

use town::{Program, Town, eventually};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const COMPANY: [&str; 3] = ["unset", "data_distributor", "cluster_controller"];
const CONTROLLER: usize = 2;
const PARTS: [Part; 6] = [
    Part {
        class: "master",
        role: "master",
    },
    Part {
        class: "resolution",
        role: "resolver",
    },
    Part {
        class: "commit_proxy",
        role: "commit_proxy",
    },
    Part {
        class: "grv_proxy",
        role: "grv_proxy",
    },
    Part {
        class: "ratekeeper",
        role: "ratekeeper",
    },
    Part {
        class: "consistency_scan",
        role: "consistency_scan",
    },
];
const PAUSES: [u64; 3] = [2, 6, 13];

struct Part {
    class: &'static str,
    role: &'static str,
}

struct Player {
    member: usize,
    role: &'static str,
}

fn all_play(town: &Town, players: &[Player]) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    let plays = |player: &Player| town.roles(&status, player.member).contains(player.role);
    (is_recovered && players.iter().all(plays)).then_some(())
}

fn keeps(town: &Town, round: usize) -> Option<()> {
    let stored = town.console(&format!("writemode on; set round {round}; get round"));
    let is_stored = stored.contains(&format!("`round' is `{round}'"));
    if !is_stored {
        println!("{stored}");
    }
    is_stored.then_some(())
}

fn disturb(town: &mut Town, frozen: usize, restarted: usize, stopped: usize, pause: u64) {
    town.signal(frozen, "-STOP");
    thread::sleep(Duration::from_secs(pause));
    town.stop(restarted);
    town.stop(stopped);
    town.resume(restarted);
    thread::sleep(Duration::from_secs(2));
    town.signal(frozen, "-CONT");
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn nobody_waits_for_ever_after_a_process_was_frozen() {
    thread::scope(|scope| {
        PROGRAMS.iter().for_each(|program| {
            scope.spawn(move || {
                let mut town = Town::found(&COMPANY);
                let players = PARTS.map(|Part { class, role }| Player {
                    member: town.join(*program, class),
                    role,
                });
                eventually(120, "the recruitments", || all_play(&town, &players));
                let first = players[0].member;
                let frozen = [CONTROLLER].into_iter().chain(players.iter().map(|player| player.member));
                let rounds = frozen.flat_map(|frozen| PAUSES.map(|pause| (frozen, pause)));
                rounds.enumerate().for_each(|(round, (frozen, pause))| {
                    let other = |step| first + (frozen.max(first) - first + round + step) % PARTS.len();
                    let mut others = (1..=PARTS.len()).map(other).filter(|other| *other != frozen);
                    let (restarted, stopped) = (others.next().unwrap(), others.next().unwrap());
                    disturb(&mut town, frozen, restarted, stopped, pause);
                    let thawed = Instant::now();
                    eventually(120, "a commit without one", || keeps(&town, round));
                    let usable = thawed.elapsed().as_secs_f64();
                    town.resume(stopped);
                    eventually(180, "every role in its place", || all_play(&town, &players));
                    eventually(20, "a commit with all", || keeps(&town, round));
                    println!(
                        "{program:?}: {frozen} frozen for {pause} s, {restarted} restarted, {stopped} stopped: usable after {usable:.1} s, complete after {:.1} s",
                        thawed.elapsed().as_secs_f64()
                    );
                });
            });
        });
    });
}
