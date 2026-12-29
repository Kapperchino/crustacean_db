use std::{
    cell::RefCell,
    io::{Read, Write},
    net::Ipv4Addr,
    rc::Rc,
    thread,
    time::{Duration, Instant},
};

use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
    readiness::Direction,
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority, promise::Promise};
use mio::net::{TcpListener, TcpStream};

fn reactor() -> Reactor {
    Reactor::new(Pace::default(), Silence).unwrap()
}

#[test]
fn urgent_work_runs_first_and_equal_work_in_order() {
    let reactor = reactor();
    let order = Rc::new(RefCell::new(Vec::new()));
    let work = {
        let (reactor, order) = (reactor.clone(), order.clone());
        async move {
            let plan = [
                (Priority::LOW, "low"),
                (Priority::DEFAULT_DELAY, "first"),
                (Priority::DEFAULT_DELAY, "second"),
                (Priority::READ_SOCKET, "urgent"),
            ];
            let pauses = plan.map(|(priority, name)| {
                let (pause, order) = (reactor.pause(0.0, priority), order.clone());
                async move {
                    pause.await?;
                    order.borrow_mut().push(name);
                    Ok::<_, Fault>(())
                }
            });
            futures::future::try_join_all(pauses).await
        }
    };
    reactor.block_on(work).unwrap().unwrap();
    assert_eq!(*order.borrow(), ["urgent", "first", "second", "low"]);
}

#[test]
fn a_pause_lasts_as_long_as_asked() {
    let reactor = reactor();
    let (began, host) = (Instant::now(), reactor.clone());
    let paused = async move { host.pause(0.05, Priority::DEFAULT_DELAY).await };
    reactor.block_on(paused).unwrap().unwrap();
    let lasted = began.elapsed();
    assert!((Duration::from_millis(49)..Duration::from_millis(500)).contains(&lasted));
}

#[test]
fn another_thread_wakes_the_sleeping_loop() {
    let reactor = reactor();
    let bell = reactor.bell();
    let landed = Rc::new(RefCell::new(Promise::<u32>::default()));
    thread_local! {
        static LANDING: RefCell<Option<Promise<u32>>> = const { RefCell::new(None) };
    }
    LANDING.set(Some(landed.borrow().clone()));
    let caller = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        let errand = Box::new(|| {
            let landing = LANDING.take();
            landing.iter().for_each(|landing| landing.settle(Ok(7)));
        });
        bell.ring(Priority::DEFAULT_ON_MAIN_THREAD, errand).unwrap();
    });
    let arrival = landed.borrow().promised();
    assert_eq!(reactor.block_on(arrival).unwrap(), Ok(7));
    caller.join().unwrap();
}

#[test]
fn sockets_report_when_they_can_be_read() {
    let reactor = reactor();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let place = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let mut accepted = listener.accept();
        while accepted.is_err() {
            thread::sleep(Duration::from_millis(1));
            accepted = listener.accept();
        }
        thread::sleep(Duration::from_millis(20));
        accepted.unwrap().0.write_all(b"ready").unwrap();
    });
    let mut stream = TcpStream::connect(place).unwrap();
    let registration = reactor.register(&mut stream).unwrap();
    let reading = async move {
        let readiness = &registration.readiness;
        let mut buffer = [0; 16];
        let mut length = None;
        while length.is_none() {
            readiness.wait(Direction::Inward).await?;
            let read = stream.read(&mut buffer);
            length = readiness.attempt(Direction::Inward, read).unwrap();
        }
        Ok(buffer[..length.unwrap_or_default()].to_vec())
    };
    assert_eq!(reactor.block_on(reading).unwrap().unwrap(), b"ready");
    server.join().unwrap();
}

#[test]
fn long_work_gives_way_after_its_slice() {
    let reactor = reactor();
    let host = reactor.clone();
    let working = async move {
        host.pause(0.0, Priority::DEFAULT_DELAY).await?;
        let before = host.give_way(Priority::DEFAULT_YIELD).is_some();
        thread::sleep(Duration::from_millis(3));
        Ok((before, host.give_way(Priority::DEFAULT_YIELD).is_some()))
    };
    assert_eq!(reactor.block_on(working).unwrap(), Ok((false, true)));
}
