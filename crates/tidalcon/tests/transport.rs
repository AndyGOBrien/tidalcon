//! `enroll` and `Pin` against the simulated receiver over loopback TLS.

use tidalcon::sim::{SimConfig, SimReceiver};
use std::time::Duration;
use tidalcon::{Error, Pin, enroll};

/// Waits up to 5 s for `done`; a failure cannot hang the suite.
async fn until(done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async { while !done() { tokio::time::sleep(Duration::from_millis(5)).await } }).await.expect("condition within 5 s");
}

#[tokio::test]
async fn enroll_returns_the_sim_pin_without_upgrading() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    assert_eq!(enroll(sim.addr()).await.unwrap(), sim.pin());
    until(|| sim.finished() == 1).await;
    assert_eq!((sim.app_bytes(), sim.upgrades()), (0, 0));
    assert!(sim.received().is_empty());
}

#[tokio::test]
async fn enroll_closed_port_is_tls_error() {
    let addr = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    assert!(matches!(enroll(addr).await, Err(Error::Tls)));
}

#[test]
fn pin_hex_round_trip() {
    let pin = Pin(std::array::from_fn(|i| (i * 7) as u8));
    let hex = pin.to_string();
    assert_eq!(hex, "00070e151c232a31383f464d545b626970777e858c939aa1a8afb6bdc4cbd2d9");
    assert_eq!(format!("{pin:?}"), hex);
    assert_eq!(hex.parse::<Pin>().unwrap(), pin);
    assert_eq!(hex.to_uppercase().parse::<Pin>().unwrap(), pin);
}

#[test]
fn pin_rejects_bad_input() {
    let hex = "00".repeat(32);
    for bad in ["", &hex[1..], &format!("{hex}0"), &format!("{hex}00"), &hex.replacen('0', "g", 1), &hex.replacen("00", "+0", 1), &hex.replacen("00", "é", 1)] {
        assert!(matches!(bad.parse::<Pin>(), Err(Error::InvalidArgument)), "{bad}");
    }
}
