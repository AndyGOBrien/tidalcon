//! Receiver discovery over DNS-SD (protocol §4).

use crate::Error;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

/// One resolved `_tidalconnect._tcp` service instance.
pub struct Record { pub txt: BTreeMap<String, String>, pub target: String, pub port: u16, pub addrs: Vec<IpAddr> }
#[derive(Debug, Clone, PartialEq)]
pub struct Receiver { pub id: String, pub name: String, pub model: String, pub addr: SocketAddr, pub txt: BTreeMap<String, String> }

/// One receiver per TXT `id`, sorted by id (§4.4). Records of one id that disagree on
/// target or port are ambiguous; the address is the first IPv4, else the first IPv6.
pub fn select(records: Vec<Record>) -> Result<Vec<Receiver>, Error> {
    let mut groups: BTreeMap<String, Vec<Record>> = BTreeMap::new();
    for r in records { if let Some(id) = r.txt.get("id").cloned() { groups.entry(id).or_default().push(r); } }
    let mut out = Vec::new();
    for (id, group) in groups {
        let first = &group[0];
        if group.iter().any(|r| r.target != first.target || r.port != first.port) { return Err(Error::Ambiguous); }
        let mut addrs = group.iter().flat_map(|r| &r.addrs);
        // ponytail: IPv6 link-local scope ids are dropped, so an IPv6-only receiver is unreachable; IPv6 transport is untested in the protocol research. Carry the scope into SocketAddrV6 when a real IPv6-only receiver shows up.
    let Some(&ip) = addrs.clone().find(|a| a.is_ipv4()).or_else(|| addrs.next()) else { continue };
        let txt = |k: &str| first.txt.get(k).cloned().unwrap_or_default();
        out.push(Receiver { name: txt("fn"), model: txt("mn"), addr: SocketAddr::new(ip, first.port), txt: first.txt.clone(), id });
    }
    Ok(out)
}

/// Browses `_tidalconnect._tcp.local.` for `timeout`, then `select`s the resolved services.
/// A timeout too large to add to now is `InvalidArgument`; a failed event channel is `Discovery`.
pub async fn discover(timeout: Duration) -> Result<Vec<Receiver>, Error> {
    let deadline = tokio::time::Instant::now().checked_add(timeout).ok_or(Error::InvalidArgument)?;
    let daemon = Shutdown(mdns_sd::ServiceDaemon::new().map_err(|_| Error::Discovery)?);
    let events = daemon.0.browse("_tidalconnect._tcp.local.").map_err(|_| Error::Discovery)?;
    // Latest resolution per service instance: a re-announce replaces, never disagrees with, itself.
    let mut records = BTreeMap::new();
    // `timeout_at` polls a ready receive before its deadline, so check the deadline first.
    while tokio::time::Instant::now() < deadline {
        let Ok(event) = tokio::time::timeout_at(deadline, events.recv_async()).await else { break };
        if let mdns_sd::ServiceEvent::ServiceResolved(s) = event.map_err(|_| Error::Discovery)? {
            let mut addrs: Vec<IpAddr> = s.addresses.iter().map(|a| a.to_ip_addr()).collect();
            addrs.sort();
            records.insert(s.fullname, Record { txt: s.txt_properties.into_property_map_str().into_iter().collect(), target: s.host, port: s.port, addrs });
        }
    }
    select(records.into_values().collect())
}

/// Asks the mdns-sd worker thread to exit on every path out of `discover`, including
/// cancellation: the daemon handle is only a command sender and does not stop it on drop.
struct Shutdown(mdns_sd::ServiceDaemon);
impl Drop for Shutdown { fn drop(&mut self) { let _ = self.0.shutdown(); } }

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "0123456789abcdef0123456789abcdef";
    const ID2: &str = "fedcba9876543210fedcba9876543210";

    fn rec(txt: &[(&str, &str)], target: &str, port: u16, addrs: &[&str]) -> Record {
        Record { txt: txt.iter().map(|&(k, v)| (k.into(), v.into())).collect(), target: target.into(), port, addrs: addrs.iter().map(|a| a.parse().unwrap()).collect() }
    }

    #[test]
    fn wiim_and_denon_txt() {
        let wiim = rec(&[("mn", "Wiim Sound"), ("ca", "0"), ("id", ID), ("ve", "1"), ("fn", "Living Room")], "wiim.local.", 2019, &["192.0.2.10"]);
        let denon = rec(&[("mn", "Denon AVR-X1800H"), ("ca", "1"), ("id", ID2), ("fn", "Den Receiver"), ("ve", "1")], "denon.local.", 3100, &["192.0.2.20"]);
        let txt = wiim.txt.clone();
        let out = select(vec![denon, wiim]).unwrap();
        assert_eq!(out[0], Receiver { id: ID.into(), name: "Living Room".into(), model: "Wiim Sound".into(), addr: "192.0.2.10:2019".parse().unwrap(), txt });
        assert_eq!((out[1].id.as_str(), out[1].name.as_str(), out[1].model.as_str()), (ID2, "Den Receiver", "Denon AVR-X1800H"));
        assert_eq!(out[1].addr, "192.0.2.20:3100".parse().unwrap());
        assert_eq!(out[1].txt["ca"], "1");
    }

    #[test]
    fn missing_id_dropped_and_names_default() {
        let out = select(vec![rec(&[("fn", "No Id")], "a.local.", 1, &["192.0.2.1"]), rec(&[("id", ID)], "b.local.", 2, &["192.0.2.2"])]).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].id.as_str(), out[0].name.as_str(), out[0].model.as_str()), (ID, "", ""));
    }

    #[test]
    fn ipv4_preferred_across_records() {
        let out = select(vec![rec(&[("id", ID)], "h.local.", 2019, &["2001:db8::1"]), rec(&[("id", ID)], "h.local.", 2019, &["2001:db8::2", "192.0.2.5", "192.0.2.6"])]).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].addr, "192.0.2.5:2019".parse().unwrap());
        let v6 = select(vec![rec(&[("id", ID)], "h.local.", 2019, &[]), rec(&[("id", ID)], "h.local.", 2019, &["2001:db8::1", "2001:db8::2"])]).unwrap();
        assert_eq!(v6[0].addr, "[2001:db8::1]:2019".parse().unwrap());
    }

    #[test]
    fn disagreeing_endpoints_are_ambiguous() {
        let port = select(vec![rec(&[("id", ID)], "h.local.", 2019, &["192.0.2.1"]), rec(&[("id", ID)], "h.local.", 2020, &["192.0.2.1"])]);
        assert!(matches!(port, Err(Error::Ambiguous)));
        let target = select(vec![rec(&[("id", ID)], "h.local.", 2019, &["192.0.2.1"]), rec(&[("id", ID)], "g.local.", 2019, &["192.0.2.1"])]);
        assert!(matches!(target, Err(Error::Ambiguous)));
    }

    #[test]
    fn no_addresses_dropped() {
        let out = select(vec![rec(&[("id", ID)], "h.local.", 2019, &[]), rec(&[("id", ID)], "h.local.", 2019, &[]), rec(&[("id", ID2)], "g.local.", 2019, &["192.0.2.2"])]).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].id, ID2);
    }

    #[test]
    fn sorted_by_id_and_empty_input() {
        let ids = ["c", "a", "b"];
        let out = select(ids.iter().map(|id| rec(&[("id", id)], "h.local.", 1, &["192.0.2.1"])).collect()).unwrap();
        assert_eq!(out.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(), ["a", "b", "c"]);
        assert_eq!(select(vec![]).unwrap(), vec![]);
    }

    /// `discover` for real, but only in an empty network namespace (`unshare -rn`: a new user and
    /// network namespace holding nothing but a down loopback), so no packet can leave the machine.
    /// The test re-runs itself there, and fails without `unshare` or unprivileged user namespaces.
    #[tokio::test]
    async fn discover_in_an_empty_network_namespace() {
        const NAME: &str = "discovery::tests::discover_in_an_empty_network_namespace";
        if std::env::var_os("TIDALCON_EMPTY_NETNS").is_some() {
            let dev = std::fs::read_to_string("/proc/self/net/dev").unwrap();
            let interfaces: Vec<_> = dev.lines().skip(2).filter_map(|l| Some(l.split_once(':')?.0.trim())).collect();
            assert_eq!(interfaces, ["lo"], "refusing to browse outside an empty network namespace");
            assert_eq!(discover(Duration::from_millis(100)).await.unwrap(), vec![]);
            return;
        }
        use std::process::{Command, Stdio};
        let usable = Command::new("unshare").args(["-rn", "true"]).stderr(Stdio::null()).status().is_ok_and(|s| s.success());
        assert!(usable, "this test needs `unshare -rn` (util-linux, unprivileged user namespaces)");
        let mut child = Command::new("unshare").arg("-rn").arg(std::env::current_exe().unwrap()).args(["--exact", NAME, "--test-threads=1"])
            .env("TIDALCON_EMPTY_NETNS", "1").stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while child.try_wait().unwrap().is_none() {
            if std::time::Instant::now() >= deadline { let _ = child.kill(); panic!("child did not finish within 10 s") }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let out = child.wait_with_output().unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && text.contains("1 passed"), "{text}{}", String::from_utf8_lossy(&out.stderr));
    }

    #[tokio::test]
    async fn overflowing_timeout_is_invalid_before_any_daemon() {
        assert!(matches!(discover(Duration::MAX).await, Err(Error::InvalidArgument)));
    }
}
