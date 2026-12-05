//! Helpers to get an IP link up over a Thunderbolt / USB cable.
//!
//! Thunderbolt and USB4 host-to-host links appear as a virtual Ethernet interface
//! (Linux `thunderbolt-net`, macOS "Thunderbolt Bridge", Windows "Thunderbolt Networking").
//! USB 2.0 needs either a host-to-host *bridge cable* (a cable with a chip in the middle) or one side
//! in device/gadget mode (Android USB tethering/RNDIS, Raspberry Pi `g_ether`, ...).
//! A plain USB-A to USB-A cable must NOT be used: it can short the 5 V rails and damage both ports.
use crate::link::{self, LinkKind};
use anyhow::{bail, Result};
use std::net::Ipv4Addr;

pub fn print_status() {
    let ifs = link::list_ifaces();
    if ifs.is_empty() {
        println!("No IPv4 interfaces found. Connect the cable and enable the network bridge (see `tbridge net setup`).");
        return;
    }
    println!("{:<18} {:<16} {:<15} {:<10} {}", "INTERFACE", "ADDRESS", "LINK", "SPEED", "NOTE");
    for i in ifs {
        let speed = i.speed_mbps.map(|s| if s >= 1000 { format!("{} Gb/s", s / 1000) } else { format!("{s} Mb/s") }).unwrap_or_else(|| "?".into());
        println!("{:<18} {:<16} {:<15} {:<10} {}", i.name, i.ip, i.kind.to_string(), speed, i.note);
    }
    println!("\nTip: Thunderbolt/USB4 links usually show up as thunderbolt0 (Linux), bridge0 (macOS) or 'Thunderbolt Networking' (Windows).");
}

pub fn parse_cidr(s: &str) -> Result<(Ipv4Addr, u8)> {
    let (ip, p) = s.split_once('/').unwrap_or((s, "24"));
    let ip: Ipv4Addr = ip.parse()?;
    let p: u8 = p.parse()?;
    if p > 30 {
        bail!("prefix must be <= 30");
    }
    Ok((ip, p))
}

fn mask(prefix: u8) -> Ipv4Addr {
    Ipv4Addr::from(u32::MAX << (32 - prefix as u32))
}

/// Commands that give `iface` a static address. Run each side with a different host address,
/// e.g. 10.77.0.1/24 and 10.77.0.2/24.
pub fn setup_commands(iface: &str, cidr: &str, kind_hint: Option<LinkKind>) -> Result<Vec<Vec<String>>> {
    let (ip, p) = parse_cidr(cidr)?;
    let m = mask(p);
    let c = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let mut cmds: Vec<Vec<String>> = vec![];
    if cfg!(target_os = "linux") {
        if matches!(kind_hint, Some(LinkKind::Tb4 | LinkKind::Tb5) | None) {
            cmds.push(c(&["modprobe", "thunderbolt-net"]));
        }
        cmds.push(c(&["ip", "link", "set", iface, "up"]));
        cmds.push(c(&["ip", "addr", "replace", &format!("{ip}/{p}"), "dev", iface]));
        cmds.push(c(&["ip", "link", "set", iface, "mtu", "9000"]));
    } else if cfg!(target_os = "macos") {
        // `iface` is the macOS *service* name, e.g. "Thunderbolt Bridge"
        cmds.push(c(&["networksetup", "-setmanual", iface, &ip.to_string(), &m.to_string()]));
    } else if cfg!(target_os = "windows") {
        cmds.push(c(&["netsh", "interface", "ip", "set", "address", &format!("name={iface}"), "static", &ip.to_string(), &m.to_string()]));
    } else {
        bail!("unsupported OS for automatic setup");
    }
    Ok(cmds)
}

pub fn run_setup(iface: &str, cidr: &str, apply: bool) -> Result<()> {
    let hint = link::list_ifaces().into_iter().find(|i| i.name == iface).map(|i| i.kind);
    let cmds = setup_commands(iface, cidr, hint)?;
    for cmd in &cmds {
        println!("$ {}", cmd.join(" "));
        if apply {
            let st = std::process::Command::new(&cmd[0]).args(&cmd[1..]).status()?;
            if !st.success() {
                eprintln!("  (command failed: {st}; you may need administrator/root rights)");
            }
        }
    }
    if !apply {
        println!("\nDry run. Re-run with --apply (as root/Administrator) to execute, then use the other address on the other machine.");
    }
    Ok(())
}
