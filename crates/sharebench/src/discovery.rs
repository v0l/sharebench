use std::collections::BTreeMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};

use crate::node::Node;
use crate::wire::clean_name;

const SERVICE: &str = "_sharebench._tcp.local.";

#[derive(Debug, Clone, serde::Serialize)]
pub struct Found {
    pub id: String,
    pub name: String,
    pub addrs: Vec<SocketAddr>,
}

pub struct Advert {
    daemon: ServiceDaemon,
    fullname: String,
}

impl Drop for Advert {
    fn drop(&mut self) {
        if let Ok(done) = self.daemon.unregister(&self.fullname) {
            let _ = done.recv_timeout(Duration::from_secs(1));
        }
        let _ = self.daemon.shutdown();
    }
}

pub fn advertise(node: &Node, port: u16) -> io::Result<Advert> {
    let daemon = ServiceDaemon::new().map_err(io::Error::other)?;
    let instance = &node.id()[..16];
    let properties = [("id", node.id()), ("name", node.name())];
    let info = ServiceInfo::new(
        SERVICE,
        instance,
        &format!("{instance}.local."),
        "",
        port,
        &properties[..],
    )
    .map_err(io::Error::other)?
    .enable_addr_auto();
    let fullname = info.get_fullname().to_owned();
    daemon.register(info).map_err(io::Error::other)?;
    log::info!("advertising {fullname} on port {port}");
    Ok(Advert { daemon, fullname })
}

pub fn browse(wait: Duration, enough: impl Fn(&[Found]) -> bool) -> io::Result<Vec<Found>> {
    let daemon = ServiceDaemon::new().map_err(io::Error::other)?;
    let events = daemon.browse(SERVICE).map_err(io::Error::other)?;
    let deadline = std::time::Instant::now() + wait;
    let mut found = BTreeMap::new();
    let mut list = Vec::new();
    while let Some(left) = deadline.checked_duration_since(std::time::Instant::now()) {
        let Ok(event) = events.recv_timeout(left) else {
            break;
        };
        let ServiceEvent::ServiceResolved(info) = event else {
            continue;
        };
        let Some(id) = info.get_property_val_str("id") else {
            continue;
        };
        if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let mut addrs: Vec<SocketAddr> = info
            .get_addresses()
            .iter()
            .map(|a| a.to_ip_addr())
            .filter(IpAddr::is_ipv4)
            .map(|a| SocketAddr::new(a, info.get_port()))
            .collect();
        if addrs.is_empty() {
            continue;
        }
        addrs.sort_by_key(|a| (a.ip().is_loopback(), *a));
        let name = clean_name(info.get_property_val_str("name").unwrap_or_default());
        found.insert(
            id.to_owned(),
            Found {
                id: id.to_owned(),
                name,
                addrs,
            },
        );
        list = found.values().cloned().collect();
        if enough(&list) {
            break;
        }
    }
    let _ = daemon.shutdown();
    Ok(list)
}
