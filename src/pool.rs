//! Node inventory (CPU / RAM / GPU) and the remote-RAM block store.
use crate::proto::*;
use std::collections::HashMap;
use std::process::Command;

// ------------------------------------------------------------------ RAM pool

struct MemBlock {
    data: Vec<u8>,
    persist: bool,
    owner: u64,
}

/// Memory donated to peers. Blocks live in this node's RAM; they are freed when the owning
/// connection closes unless allocated with `persist`.
pub struct MemPool {
    pub cap: u64,
    pub used: u64,
    next: u64,
    blocks: HashMap<u64, MemBlock>,
}

impl MemPool {
    pub fn new(cap: u64) -> Self {
        Self { cap, used: 0, next: 1, blocks: HashMap::new() }
    }

    pub fn alloc(&mut self, size: u64, persist: bool, owner: u64) -> Result<u64, String> {
        if self.used.checked_add(size).map_or(true, |t| t > self.cap) {
            return Err(format!("pool exhausted: {} free of {}", self.cap - self.used, self.cap));
        }
        let size_us = usize::try_from(size).map_err(|_| "size too large for this platform".to_string())?;
        let id = self.next;
        self.next += 1;
        self.used += size;
        // zeroed allocation is lazily committed by the OS
        self.blocks.insert(id, MemBlock { data: vec![0u8; size_us], persist, owner });
        Ok(id)
    }

    pub fn write(&mut self, id: u64, off: u64, data: &[u8]) -> Result<(), String> {
        let b = self.blocks.get_mut(&id).ok_or("no such block")?;
        let end = off.checked_add(data.len() as u64).ok_or("overflow")?;
        if end > b.data.len() as u64 {
            return Err("write out of range".into());
        }
        b.data[off as usize..end as usize].copy_from_slice(data);
        Ok(())
    }

    pub fn read(&self, id: u64, off: u64, len: u64) -> Result<Vec<u8>, String> {
        let b = self.blocks.get(&id).ok_or("no such block")?;
        let end = off.checked_add(len).ok_or("overflow")?;
        if end > b.data.len() as u64 {
            return Err("read out of range".into());
        }
        Ok(b.data[off as usize..end as usize].to_vec())
    }

    pub fn free(&mut self, id: u64) -> Result<(), String> {
        let b = self.blocks.remove(&id).ok_or("no such block")?;
        self.used -= b.data.len() as u64;
        Ok(())
    }

    pub fn free_owner(&mut self, owner: u64) {
        let ids: Vec<u64> = self.blocks.iter().filter(|(_, b)| b.owner == owner && !b.persist).map(|(i, _)| *i).collect();
        for i in ids {
            let _ = self.free(i);
        }
    }

    pub fn list(&self) -> Vec<MemBlockInfo> {
        let mut v: Vec<_> = self.blocks.iter().map(|(id, b)| MemBlockInfo { id: *id, size: b.data.len() as u64, persist: b.persist }).collect();
        v.sort_by_key(|b| b.id);
        v
    }
}

// ------------------------------------------------------------------ inventory

pub fn node_info(id: &str, services: &Services, pool: &MemPool) -> NodeInfo {
    use sysinfo::System;
    let mut sys = System::new();
    sys.refresh_memory();
    sys.refresh_cpu_all();
    NodeInfo {
        id: id.to_string(),
        hostname: System::host_name().unwrap_or_else(|| "unknown".into()),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        version: VERSION.to_string(),
        cpu_brand: sys.cpus().first().map(|c| c.brand().trim().to_string()).unwrap_or_default(),
        cpu_cores: sys.cpus().len() as u32,
        ram_total: sys.total_memory(),
        ram_available: sys.available_memory(),
        gpus: gpus_cached(),
        services: services.clone(),
        pool_capacity: pool.cap,
        pool_used: pool.used,
    }
}

fn run(cmd: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(cmd).args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// GPU enumeration can be slow (PowerShell / system_profiler on a busy machine), so it runs on a
/// background thread, is cached for a minute, and never blocks an Info request for more than ~2 s.
fn gpus_cached() -> Vec<GpuInfo> {
    use std::sync::{Mutex, OnceLock};
    use std::time::{Duration, Instant};
    type Cache = (Option<Instant>, Vec<GpuInfo>, bool);
    static C: OnceLock<Mutex<Cache>> = OnceLock::new();
    let c = C.get_or_init(|| Mutex::new((None, vec![], false)));
    let (fresh, cached, busy) = {
        let g = c.lock().unwrap();
        (g.0.map(|t| t.elapsed() < Duration::from_secs(60)).unwrap_or(false), g.1.clone(), g.2)
    };
    if fresh {
        return cached;
    }
    if !busy {
        c.lock().unwrap().2 = true;
        std::thread::spawn(move || {
            let v = detect_gpus();
            let mut g = C.get().unwrap().lock().unwrap();
            *g = (Some(Instant::now()), v, false);
        });
    }
    let end = Instant::now() + Duration::from_secs(2);
    while Instant::now() < end {
        std::thread::sleep(Duration::from_millis(50));
        let g = c.lock().unwrap();
        if g.0.is_some() && !g.2 {
            return g.1.clone();
        }
    }
    cached
}

/// Best-effort GPU enumeration without linking any GPU API.
pub fn detect_gpus() -> Vec<GpuInfo> {
    let mut v = nvidia_smi();
    #[cfg(target_os = "linux")]
    v.extend(linux_drm(!v.is_empty()));
    #[cfg(target_os = "macos")]
    v.extend(macos_gpus());
    #[cfg(target_os = "windows")]
    if v.is_empty() {
        v.extend(windows_gpus());
    }
    v
}

fn nvidia_smi() -> Vec<GpuInfo> {
    let Some(out) = run("nvidia-smi", &["--query-gpu=name,memory.total,memory.used", "--format=csv,noheader,nounits"]) else { return vec![] };
    out.lines()
        .filter_map(|l| {
            let p: Vec<&str> = l.split(',').map(|s| s.trim()).collect();
            if p.len() < 3 {
                return None;
            }
            let mib = |s: &str| s.parse::<u64>().ok().map(|x| x * 1024 * 1024);
            Some(GpuInfo { name: p[0].to_string(), vram_total: mib(p[1]), vram_used: mib(p[2]), unified_memory: false })
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn linux_drm(have_nvidia: bool) -> Vec<GpuInfo> {
    use std::fs;
    let mut v = vec![];
    let Ok(rd) = fs::read_dir("/sys/class/drm") else { return v };
    for e in rd.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        if !n.starts_with("card") || n.contains('-') {
            continue;
        }
        let dev = e.path().join("device");
        let vendor = fs::read_to_string(dev.join("vendor")).unwrap_or_default().trim().to_string();
        if vendor == "0x10de" && have_nvidia {
            continue;
        }
        let slot = fs::read_link(&dev).ok().and_then(|p| p.file_name().map(|s| s.to_string_lossy().into_owned())).unwrap_or_default();
        let name = run("lspci", &["-s", &slot, "-mm"])
            .and_then(|s| {
                let q: Vec<&str> = s.split('"').collect();
                (q.len() > 5).then(|| format!("{} {}", q[3], q[5]))
            })
            .unwrap_or_else(|| format!("GPU {vendor} ({slot})"));
        let rd_u64 = |f: &str| fs::read_to_string(dev.join(f)).ok().and_then(|s| s.trim().parse::<u64>().ok());
        v.push(GpuInfo { name, vram_total: rd_u64("mem_info_vram_total"), vram_used: rd_u64("mem_info_vram_used"), unified_memory: false });
    }
    v
}

#[cfg(target_os = "macos")]
fn macos_gpus() -> Vec<GpuInfo> {
    let Some(out) = run("system_profiler", &["SPDisplaysDataType", "-json"]) else { return vec![] };
    let Ok(j) = serde_json::from_str::<serde_json::Value>(&out) else { return vec![] };
    j["SPDisplaysDataType"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|g| {
                    let name = g["sppci_model"].as_str().unwrap_or("GPU").to_string();
                    let vram = g["spdisplays_vram"].as_str().and_then(|s| {
                        let mut it = s.split_whitespace();
                        let n: u64 = it.next()?.parse().ok()?;
                        Some(match it.next()? { "GB" => n << 30, "MB" => n << 20, _ => return None })
                    });
                    GpuInfo { unified_memory: name.starts_with("Apple"), name, vram_total: vram, vram_used: None }
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(target_os = "windows")]
fn windows_gpus() -> Vec<GpuInfo> {
    let ps = "Get-CimInstance Win32_VideoController | Select-Object Name,AdapterRAM | ConvertTo-Json -Compress";
    let Some(out) = run("powershell", &["-NoProfile", "-Command", ps]) else { return vec![] };
    let Ok(j) = serde_json::from_str::<serde_json::Value>(&out) else { return vec![] };
    let items = match j {
        serde_json::Value::Array(a) => a,
        o => vec![o],
    };
    items
        .iter()
        .map(|g| GpuInfo {
            name: g["Name"].as_str().unwrap_or("GPU").to_string(),
            // AdapterRAM is a 32-bit field: unreliable above 4 GiB
            vram_total: g["AdapterRAM"].as_u64(),
            vram_used: None,
            unified_memory: false,
        })
        .collect()
}


// ------------------------------------------------------------------ placement

/// Constraints for choosing a machine (shared by the CLI and the GUI).
#[derive(Default, Clone, Debug)]
pub struct Filter {
    pub need_gpu: bool,
    pub min_ram: u64,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub host: Option<String>,
}

pub fn eligible(i: &NodeInfo, f: &Filter) -> bool {
    let eq = |want: &Option<String>, have: &str| want.as_ref().map_or(true, |w| w.trim().is_empty() || w.eq_ignore_ascii_case(have));
    i.services.exec && (!f.need_gpu || !i.gpus.is_empty()) && i.ram_available >= f.min_ram && eq(&f.os, &i.os) && eq(&f.arch, &i.arch) && eq(&f.host, &i.hostname)
}

/// GPU memory (or unified RAM) when a GPU is needed, otherwise free RAM.
pub fn score(i: &NodeInfo, f: &Filter) -> u64 {
    if f.need_gpu {
        i.gpus.iter().map(|g| if g.unified_memory { i.ram_available } else { g.vram_total.unwrap_or(0) }).max().unwrap_or(0)
    } else {
        i.ram_available
    }
}

/// Index of the best eligible node.
pub fn pick(nodes: &[NodeInfo], f: &Filter) -> Option<usize> {
    nodes.iter().enumerate().filter(|(_, i)| eligible(i, f)).max_by_key(|(_, i)| score(i, f)).map(|(k, _)| k)
}
