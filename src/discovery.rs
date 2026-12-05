//! LAN / point-to-point discovery over UDP broadcast (no mDNS dependency, works on bare
//! link-local Thunderbolt/USB bridges where nothing else is configured).
use crate::link::{self, LinkKind};
use crate::proto::DISCOVERY_PORT;
use anyhow::Result;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::net::UdpSocket;

const PROBE: &[u8] = b"TBRIDGE?";

#[derive(Debug, Clone)]
pub struct Found {
    pub ip: IpAddr,
    pub port: u16,
    pub hostname: String,
    pub id: String,
    pub link: LinkKind,
    pub iface: String,
}

/// Run alongside `serve`: answers probes with our service port.
pub async fn respond(port: u16, hostname: String, id: String) -> Result<()> {
    let sock = {
        let s = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None)?;
        s.set_reuse_address(true)?;
        s.set_nonblocking(true)?;
        s.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, DISCOVERY_PORT)).into())?;
        UdpSocket::from_std(s.into())?
    };
    let reply = format!("TBRIDGE!\t{port}\t{hostname}\t{id}");
    let mut buf = [0u8; 64];
    loop {
        let (n, from) = sock.recv_from(&mut buf).await?;
        if &buf[..n] == PROBE {
            let _ = sock.send_to(reply.as_bytes(), from).await;
        }
    }
}

/// Probe every IPv4 interface (and the global broadcast) and collect answers.
pub async fn discover(wait: Duration) -> Result<Vec<Found>> {
    let ifaces = link::list_ifaces();
    let mut socks = vec![];
    for i in &ifaces {
        let Ok(s) = UdpSocket::bind((i.ip, 0)).await else { continue };
        let _ = s.set_broadcast(true);
        let bcast = Ipv4Addr::from(u32::from(i.ip) | !u32::from(i.netmask));
        for dst in [bcast, Ipv4Addr::BROADCAST] {
            let _ = s.send_to(PROBE, (dst, DISCOVERY_PORT)).await;
        }
        socks.push(s);
    }
    let mut found: Vec<Found> = vec![];
    let deadline = tokio::time::Instant::now() + wait;
    let mut buf = [0u8; 512];
    // Poll all sockets round-robin until the deadline.
    while tokio::time::Instant::now() < deadline {
        for s in &socks {
            if let Ok(Ok((n, from))) = tokio::time::timeout(Duration::from_millis(30), s.recv_from(&mut buf)).await {
                let txt = String::from_utf8_lossy(&buf[..n]).into_owned();
                let p: Vec<&str> = txt.split('\t').collect();
                if p.len() >= 4 && p[0] == "TBRIDGE!" {
                    let ip = from.ip();
                    if found.iter().any(|f| f.id == p[3] && f.ip == ip) {
                        continue;
                    }
                    let (link, iface) = link::iface_for_peer(ip).map(|i| (i.kind, i.name)).unwrap_or((LinkKind::Lan, String::new()));
                    found.push(Found { ip, port: p[1].parse().unwrap_or(crate::proto::DEFAULT_PORT), hostname: p[2].into(), id: p[3].into(), link, iface });
                }
            }
        }
    }
    Ok(found)
}
