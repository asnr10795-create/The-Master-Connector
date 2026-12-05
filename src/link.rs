//! Link detection + per-link tuning profiles for Thunderbolt 5 / Thunderbolt 4 / USB 2.0.
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};
use tokio::net::TcpStream;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
pub enum LinkKind {
    /// Detect from the network interface that reaches the peer.
    Auto,
    /// Thunderbolt 5 (80 Gbit/s)
    Tb5,
    /// Thunderbolt 4 / USB4 (40 Gbit/s)
    Tb4,
    /// USB 2.0 (480 Mbit/s)
    Usb2,
    /// Anything else (Ethernet, Wi-Fi, loopback)
    Lan,
}

impl std::fmt::Display for LinkKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            LinkKind::Auto => "auto",
            LinkKind::Tb5 => "Thunderbolt 5",
            LinkKind::Tb4 => "Thunderbolt 4",
            LinkKind::Usb2 => "USB 2.0",
            LinkKind::Lan => "LAN/other",
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Profile {
    /// Parallel data connections for a single large transfer.
    pub streams: usize,
    /// Bytes per data frame.
    pub chunk: usize,
    /// Try LZ4 on frames (adaptive: backs off on incompressible data).
    pub compress: bool,
    /// Socket send/recv buffer.
    pub sock_buf: usize,
    /// Block size for resume / delta hashing.
    pub hash_block: u32,
}

impl LinkKind {
    pub fn profile(self) -> Profile {
        const MI: usize = 1 << 20;
        match self {
            LinkKind::Tb5 => Profile { streams: 8, chunk: 4 * MI, compress: false, sock_buf: 16 * MI, hash_block: MI as u32 },
            LinkKind::Tb4 => Profile { streams: 6, chunk: 2 * MI, compress: false, sock_buf: 8 * MI, hash_block: MI as u32 },
            // USB 2.0 tops out near 35-40 MB/s: parallel streams only add overhead, compression helps.
            LinkKind::Usb2 => Profile { streams: 1, chunk: 256 * 1024, compress: true, sock_buf: MI, hash_block: 256 * 1024 },
            LinkKind::Lan | LinkKind::Auto => Profile { streams: 4, chunk: MI, compress: false, sock_buf: 4 * MI, hash_block: MI as u32 },
        }
    }
}

pub fn tune(s: &TcpStream, p: &Profile) {
    let _ = s.set_nodelay(true);
    let sr = socket2::SockRef::from(s);
    let _ = sr.set_recv_buffer_size(p.sock_buf);
    let _ = sr.set_send_buffer_size(p.sock_buf);
    let _ = sr.set_keepalive(true);
}

#[derive(Clone, Debug)]
pub struct IfaceInfo {
    pub name: String,
    pub ip: Ipv4Addr,
    pub netmask: Ipv4Addr,
    pub kind: LinkKind,
    pub speed_mbps: Option<u64>,
    pub note: String,
}

pub fn list_ifaces() -> Vec<IfaceInfo> {
    let Ok(ifs) = if_addrs::get_if_addrs() else { return vec![] };
    ifs.into_iter()
        .filter_map(|i| match i.addr {
            if_addrs::IfAddr::V4(v4) if !v4.ip.is_loopback() => {
                let (kind, speed, note) = detect_kind(&i.name);
                Some(IfaceInfo { name: i.name, ip: v4.ip, netmask: v4.netmask, kind, speed_mbps: speed, note })
            }
            _ => None,
        })
        .collect()
}

fn same_subnet(a: Ipv4Addr, b: Ipv4Addr, mask: Ipv4Addr) -> bool {
    (u32::from(a) & u32::from(mask)) == (u32::from(b) & u32::from(mask))
}

/// Which local interface reaches this peer?
pub fn iface_for_peer(peer: IpAddr) -> Option<IfaceInfo> {
    let IpAddr::V4(p) = peer else { return None };
    if p.is_loopback() {
        return None;
    }
    list_ifaces().into_iter().find(|i| same_subnet(i.ip, p, i.netmask))
}

/// Turn `Auto` into a concrete kind using the interface that reaches the peer.
pub fn resolve(kind: LinkKind, peer: IpAddr) -> LinkKind {
    if kind != LinkKind::Auto {
        return kind;
    }
    iface_for_peer(peer).map(|i| i.kind).filter(|k| *k != LinkKind::Auto).unwrap_or(LinkKind::Lan)
}

// ---------------------------------------------------------------- detection

#[cfg_attr(target_os = "linux", allow(dead_code))]
fn run_cmd(cmd: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(cmd).args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

fn tb_kind_from_gbps(g: u64) -> LinkKind {
    if g >= 80 { LinkKind::Tb5 } else { LinkKind::Tb4 }
}

#[cfg(target_os = "linux")]
fn detect_kind(name: &str) -> (LinkKind, Option<u64>, String) {
    use std::fs;
    use std::path::Path;
    let base = format!("/sys/class/net/{name}");
    let driver = fs::read_link(format!("{base}/device/driver"))
        .ok()
        .and_then(|p| p.file_name().map(|s| s.to_string_lossy().into_owned()))
        .unwrap_or_default();
    let real = fs::canonicalize(&base).map(|p| p.to_string_lossy().into_owned()).unwrap_or_default();

    if driver.contains("thunderbolt") || name.starts_with("thunderbolt") {
        // Negotiated lane speed is exposed on the thunderbolt bus devices.
        let mut best = 0u64;
        if let Ok(rd) = fs::read_dir("/sys/bus/thunderbolt/devices") {
            for e in rd.flatten() {
                for f in ["rx_speed", "tx_speed"] {
                    if let Ok(s) = fs::read_to_string(e.path().join(f)) {
                        if let Some(n) = s.split_whitespace().next().and_then(|x| x.parse::<u64>().ok()) {
                            best = best.max(n);
                        }
                    }
                }
            }
        }
        let k = if best > 0 { tb_kind_from_gbps(best) } else { LinkKind::Tb4 };
        let note = if best > 0 { format!("thunderbolt-net, negotiated {best} Gb/s") } else { "thunderbolt-net (speed unknown, assuming TB4)".into() };
        return (k, if best > 0 { Some(best * 1000) } else { None }, note);
    }
    if real.contains("/usb") {
        // Walk up from the net device to the USB device node and read "speed" (Mbit/s).
        let mut p = Path::new(&real).to_path_buf();
        let mut speed = None;
        for _ in 0..8 {
            if let Ok(s) = fs::read_to_string(p.join("speed")) {
                speed = s.trim().parse::<u64>().ok();
                if speed.is_some() {
                    break;
                }
            }
            if !p.pop() {
                break;
            }
        }
        return match speed {
            Some(s) if s <= 480 => (LinkKind::Usb2, Some(s), format!("USB device, {s} Mb/s ({driver})")),
            Some(s) => (LinkKind::Lan, Some(s), format!("USB device at {s} Mb/s, treated as generic LAN")),
            None => (LinkKind::Lan, None, "USB device (speed unknown)".into()),
        };
    }
    let speed = fs::read_to_string(format!("{base}/speed")).ok().and_then(|s| s.trim().parse::<i64>().ok()).filter(|s| *s > 0).map(|s| s as u64);
    (LinkKind::Lan, speed, driver)
}

#[cfg(target_os = "macos")]
fn detect_kind(name: &str) -> (LinkKind, Option<u64>, String) {
    let ports = run_cmd("networksetup", &["-listallhardwareports"]).unwrap_or_default();
    let (mut port, mut found) = (String::new(), None);
    for line in ports.lines() {
        if let Some(p) = line.strip_prefix("Hardware Port:") {
            port = p.trim().to_string();
        } else if let Some(d) = line.strip_prefix("Device:") {
            if d.trim() == name {
                found = Some(port.clone());
            }
        }
    }
    let Some(port) = found else { return (LinkKind::Lan, None, String::new()) };
    let pl = port.to_lowercase();
    if pl.contains("thunderbolt") {
        let sp = run_cmd("system_profiler", &["SPThunderboltDataType"]).unwrap_or_default();
        let mut best = 0u64;
        for l in sp.lines() {
            if let Some(i) = l.find("Up to ") {
                if let Some(n) = l[i + 6..].split_whitespace().next().and_then(|x| x.parse::<u64>().ok()) {
                    best = best.max(n);
                }
            }
        }
        let k = if best > 0 { tb_kind_from_gbps(best) } else { LinkKind::Tb4 };
        return (k, if best > 0 { Some(best * 1000) } else { None }, format!("{port} (port capability {best} Gb/s)"));
    }
    if ["rndis", "gadget", "iphone usb", "android"].iter().any(|k| pl.contains(k)) {
        return (LinkKind::Usb2, Some(480), port);
    }
    (LinkKind::Lan, None, port)
}

#[cfg(target_os = "windows")]
fn detect_kind(name: &str) -> (LinkKind, Option<u64>, String) {
    let ps = "Get-NetAdapter | Select-Object Name,InterfaceDescription,LinkSpeed | ConvertTo-Json -Compress";
    let Some(out) = run_cmd("powershell", &["-NoProfile", "-Command", ps]) else { return (LinkKind::Lan, None, String::new()) };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&out) else { return (LinkKind::Lan, None, String::new()) };
    let items = match v {
        serde_json::Value::Array(a) => a,
        o => vec![o],
    };
    for it in items {
        let n = it["Name"].as_str().unwrap_or("");
        let d = it["InterfaceDescription"].as_str().unwrap_or("");
        if n != name && d != name {
            continue;
        }
        let dl = d.to_lowercase();
        let mut parts = it["LinkSpeed"].as_str().unwrap_or("").split_whitespace();
        let speed = parts.next().and_then(|x| x.parse::<f64>().ok()).map(|x| match parts.next().unwrap_or("") {
            "Gbps" => (x * 1000.0) as u64,
            "Mbps" => x as u64,
            "Kbps" => (x / 1000.0) as u64,
            _ => x as u64,
        });
        if dl.contains("thunderbolt") || dl.contains("usb4") {
            let k = speed.map(|s| tb_kind_from_gbps(s / 1000)).unwrap_or(LinkKind::Tb4);
            return (k, speed, d.to_string());
        }
        if dl.contains("rndis") || dl.contains("remote ndis") || dl.contains("usb") {
            return match speed {
                Some(s) if s > 480 => (LinkKind::Lan, Some(s), d.to_string()),
                s => (LinkKind::Usb2, s, d.to_string()),
            };
        }
        return (LinkKind::Lan, speed, d.to_string());
    }
    (LinkKind::Lan, None, String::new())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn detect_kind(_name: &str) -> (LinkKind, Option<u64>, String) {
    let _ = run_cmd;
    (LinkKind::Lan, None, String::new())
}
