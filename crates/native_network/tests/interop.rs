use std::{
    env, fs,
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread,
    time::Duration,
};

use crustacean_core::address::{Address, Contact};
use crustacean_knobs::book::Knobs;
use crustacean_native_network::{
    service::{Place, Remote},
    station::Native,
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::host::Host;
use crustacean_tls::settings::Settings;
use crustacean_transport::{network::PING, station::Role};
use crustacean_wire::interface::common::PingRequest;

struct Reference {
    process: Child,
    folder: PathBuf,
    port: u16,
}

impl Reference {
    fn start(program: &str) -> Self {
        let free = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = free.local_addr().unwrap().port();
        drop(free);
        let folder = env::temp_dir().join(format!("crustacean-interop-{port}"));
        fs::create_dir_all(&folder).unwrap();
        let cluster = folder.join("fdb.cluster");
        fs::write(&cluster, format!("test:test@127.0.0.1:{port}")).unwrap();
        let process = Command::new(program)
            .current_dir(&folder)
            .args(["-p", &format!("127.0.0.1:{port}"), "-C", "fdb.cluster"])
            .args(["-d", "data", "-L", "."])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        thread::sleep(Duration::from_secs(1));
        Self {
            process,
            folder,
            port,
        }
    }
}

impl Drop for Reference {
    fn drop(&mut self) {
        self.process.kill().unwrap_or_default();
        self.process.wait().map(drop).unwrap_or_default();
        fs::remove_dir_all(&self.folder).unwrap_or_default();
    }
}

#[test]
#[ignore = "needs an original fdbserver in CRUSTACEAN_REFERENCE_SERVER"]
fn an_original_server_answers() {
    let reference = Reference::start(&env::var("CRUSTACEAN_REFERENCE_SERVER").unwrap());
    let reactor = Reactor::new(Pace::default(), Silence).unwrap();
    let contact = |port: u16| Contact {
        primary: format!("127.0.0.1:{port}").parse::<Address>().unwrap(),
        secondary: None,
    };
    let client = Native::open(
        reactor.clone(),
        Role::Client,
        contact(1),
        &Knobs::default(),
        Settings::default(),
    );
    let host = reactor.clone();
    let place = Place {
        contact: contact(reference.port),
        token: PING,
    };
    let asking = async move {
        let remote: Remote<PingRequest> = Remote::at(&client, place);
        let began = host.now();
        for _ in 0..1_000 {
            remote.ask(|reply| PingRequest { reply }).await?;
        }
        Ok(host.now() - began)
    };
    let seconds = reactor.block_on(asking).unwrap().unwrap();
    println!("1000 answers in {seconds:.3} s");
}
