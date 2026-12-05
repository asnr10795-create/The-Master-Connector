use anyhow::{anyhow, bail, Context, Result};
use clap::{Parser, Subcommand};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tbridge::client::{join_remote, ConnectOpts, Client, Progress};
use tbridge::link::LinkKind;
use tbridge::proto::*;
use tbridge::server::{self, ServerConfig};
use tbridge::sync::{self, Mode, SyncOpts};
use tbridge::util::{fmt_bytes, fmt_rate, parse_size};
use tbridge::{discovery, netsetup};

#[derive(Parser)]
#[command(name = "tbridge", version, about = "Link machines of any OS/CPU architecture over Thunderbolt 5 / Thunderbolt 4 / USB 2.0")]
struct Cli {
    /// Pairing key (shared secret). Prefer TBRIDGE_KEY or --key-file over the command line.
    #[arg(long, env = "TBRIDGE_KEY", hide_env_values = true, global = true)]
    key: Option<String>,
    /// Read the pairing key from a file.
    #[arg(long, global = true)]
    key_file: Option<PathBuf>,
    /// Link type: tunes parallelism / chunking / compression. `auto` detects it from the interface.
    #[arg(long, value_enum, default_value = "auto", global = true)]
    link: LinkKind,
    /// Disable encryption (only if BOTH ends pass this). For a trusted direct cable when the CPU,
    /// not the link, is the bottleneck. The handshake is still authenticated.
    #[arg(long, global = true)]
    insecure_no_encrypt: bool,
    #[arg(short, long, global = true)]
    verbose: bool,
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the daemon on this machine.
    Serve {
        #[arg(long, default_value = "0.0.0.0:7420")]
        bind: String,
        /// Directory exposed to file transfer / sync (peers cannot leave it).
        #[arg(long, default_value = "./tbridge-share")]
        root: PathBuf,
        /// Let authenticated peers run commands on this machine.
        #[arg(long)]
        allow_exec: bool,
        #[arg(long)]
        allow_clipboard: bool,
        #[arg(long)]
        allow_input: bool,
        /// Targets peers may tunnel to: host:port, host:*, or *. Default: this machine's loopback only.
        #[arg(long)]
        allow_forward: Vec<String>,
        #[arg(long)]
        no_forward: bool,
        #[arg(long)]
        no_files: bool,
        /// RAM donated to the pool, e.g. 8G (0 = none).
        #[arg(long, default_value = "0")]
        ram_pool: String,
        #[arg(long)]
        no_discovery: bool,
    },
    /// Find tbridge daemons on all attached links.
    Discover {
        #[arg(long, default_value_t = 2)]
        wait: u64,
    },
    /// Show a peer's hardware, services and link.
    Info { peer: String },
    Ping { peer: String, #[arg(short, default_value_t = 5)] n: u32 },
    /// Measure raw link throughput (parallel streams, incompressible data).
    Bench { peer: String, #[arg(long, default_value = "512M")] size: String },
    Ls { peer: String, #[arg(default_value = "")] path: String, #[arg(short, long)] recursive: bool },
    /// Upload a file or (-r) directory.
    Put { peer: String, local: PathBuf, #[arg(default_value = "")] remote: String, #[arg(short, long)] recursive: bool, #[arg(long)] streams: Option<usize> },
    /// Download a file or (-r) directory.
    Get { peer: String, remote: String, #[arg(default_value = ".")] local: PathBuf, #[arg(short, long)] recursive: bool, #[arg(long)] streams: Option<usize>, #[arg(long)] no_verify: bool },
    /// Synchronise a local directory with a directory on the peer.
    Sync {
        peer: String,
        local: PathBuf,
        remote: String,
        #[arg(long, value_enum, default_value = "push")]
        mode: Mode,
        #[arg(long)]
        delete: bool,
        #[arg(long)]
        dry_run: bool,
        /// Re-run every N seconds.
        #[arg(long)]
        watch: Option<u64>,
    },
    /// Run a command on the peer (peer must serve --allow-exec).
    Exec {
        peer: String,
        #[arg(short, long)]
        interactive: bool,
        #[arg(long)]
        shell: bool,
        #[arg(long)]
        cwd: Option<String>,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 1.., required = true)]
        cmd: Vec<String>,
    },
    /// Tunnel a local TCP port to host:port on the peer, e.g. -L 50052:127.0.0.1:50052
    Forward { peer: String, #[arg(short = 'L', required = true)] spec: String },
    /// Donated-RAM pool on a peer.
    Ram { #[command(subcommand)] cmd: RamCmd },
    /// Compute pool: inventory and job placement across several peers.
    Pool { #[command(subcommand)] cmd: PoolCmd },
    /// Two-way clipboard sync with a peer (build with --features clipboard).
    Clip { peer: String },
    /// Share this machine's keyboard/mouse with a peer (EXPERIMENTAL; build with --features input).
    Input { peer: String },
    /// Open the graphical interface (a local web UI on 127.0.0.1).
    Gui {
        /// Port to listen on (0 = pick a free one).
        #[arg(long, default_value_t = 0)]
        port: u16,
        /// Don't open the browser automatically.
        #[arg(long)]
        no_open: bool,
    },
    /// Network bridge helpers for the Thunderbolt / USB cable.
    Net { #[command(subcommand)] cmd: NetCmd },
}

#[derive(Subcommand)]
enum RamCmd {
    Ls { peer: String },
    Alloc { peer: String, size: String },
    Put { peer: String, file: PathBuf },
    Get { peer: String, id: u64, out: PathBuf },
    Free { peer: String, id: u64 },
    Bench { peer: String, #[arg(long, default_value = "1G")] size: String },
}

#[derive(Subcommand)]
enum PoolCmd {
    Nodes { peers: Vec<String> },
    /// Run a command on the best-fitting peer.
    Run {
        #[arg(short, long, required = true)]
        peer: Vec<String>,
        #[arg(long)]
        need_gpu: bool,
        #[arg(long, default_value = "0")]
        min_ram: String,
        /// Only machines running this OS: linux | macos | windows
        #[arg(long)]
        os: Option<String>,
        /// Only machines with this CPU architecture: x86_64 | aarch64
        #[arg(long)]
        arch: Option<String>,
        /// Only the machine with this hostname (case-insensitive)
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        shell: bool,
        #[arg(last = true, num_args = 1.., required = true)]
        cmd: Vec<String>,
    },
}

#[derive(Subcommand)]
enum NetCmd {
    Status,
    /// Give an interface a static address, e.g. `net setup thunderbolt0 10.77.0.1/24 --apply`.
    Setup { iface: String, cidr: String, #[arg(long)] apply: bool },
}

fn load_key(cli: &Cli) -> Result<Vec<u8>> {
    let k = if let Some(f) = &cli.key_file {
        std::fs::read_to_string(f).with_context(|| format!("read {}", f.display()))?.trim().to_string()
    } else if let Some(k) = &cli.key {
        k.clone()
    } else {
        bail!("no pairing key: set TBRIDGE_KEY or pass --key-file (use the same key on both machines)");
    };
    if k.len() < 8 {
        bail!("pairing key must be at least 8 characters");
    }
    Ok(k.into_bytes())
}

fn opts(cli: &Cli, peer: &str) -> Result<ConnectOpts> {
    Ok(ConnectOpts { addr: peer.to_string(), key: load_key(cli)?, encrypt: !cli.insecure_no_encrypt, link: cli.link })
}

fn progress_task(p: Arc<Progress>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let t0 = std::time::Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let (d, t) = (p.done.load(Ordering::Relaxed), p.total.load(Ordering::Relaxed));
            if t > 0 {
                eprint!("\r  {} / {}  ({:.0}%)  {}   ", fmt_bytes(d), fmt_bytes(t), d as f64 * 100.0 / t as f64, fmt_rate(d, t0.elapsed().as_secs_f64()));
            }
        }
    })
}

fn print_stats(what: &str, st: &tbridge::client::XferStats) {
    eprintln!(
        "\r{what}: {} in {:.2}s, sent {} on the wire  ({})            ",
        fmt_bytes(st.bytes_total),
        st.secs,
        fmt_bytes(st.bytes_sent),
        fmt_rate(st.bytes_total, st.secs)
    );
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    let level = if cli.verbose { "debug" } else if matches!(cli.cmd, Some(Cmd::Serve { .. } | Cmd::Forward { .. } | Cmd::Gui { .. }) | None) { "info" } else { "warn" };
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| level.into())).with_writer(std::io::stderr).init();

    // double-clicked / no subcommand: open the graphical interface
    let Some(cmd) = &cli.cmd else {
        tbridge::gui::run(load_key(&cli).ok(), !cli.insecure_no_encrypt, 0, true).await?;
        return Ok(());
    };
    match cmd {
        Cmd::Serve { bind, root, allow_exec, allow_clipboard, allow_input, allow_forward, no_forward, no_files, ram_pool, no_discovery } => {
            let key = load_key(&cli)?;
            let listener = tokio::net::TcpListener::bind(bind).await.with_context(|| format!("bind {bind}"))?;
            let port = listener.local_addr()?.port();
            let id = hex::encode(rand::random::<[u8; 6]>());
            let hostname = sysinfo::System::host_name().unwrap_or_else(|| "unknown".into());
            std::fs::create_dir_all(root)?;
            let cfg = ServerConfig {
                root: root.clone(),
                key,
                encrypt: !cli.insecure_no_encrypt,
                services: Services { files: !no_files, exec: *allow_exec, clipboard: *allow_clipboard, input: *allow_input, forward: !no_forward },
                pool_capacity: parse_size(ram_pool)?,
                forward_allow: allow_forward.clone(),
                link: cli.link,
                id: id.clone(),
            };
            eprintln!("tbridge {} listening on {bind}  root={}  exec={} ram-pool={}", VERSION, root.display(), allow_exec, fmt_bytes(cfg.pool_capacity));
            if *allow_exec {
                eprintln!("WARNING: --allow-exec lets anyone with the pairing key run commands as this user.");
            }
            if cli.insecure_no_encrypt {
                eprintln!("WARNING: encryption disabled if the peer also disables it.");
            }
            if !*no_discovery {
                tokio::spawn(async move {
                    if let Err(e) = discovery::respond(port, hostname, id).await {
                        tracing::warn!("discovery disabled: {e:#}");
                    }
                });
            }
            tokio::select! {
                r = server::serve(listener, cfg) => r?,
                _ = tokio::signal::ctrl_c() => eprintln!("bye"),
            }
        }
        Cmd::Discover { wait } => {
            let found = discovery::discover(Duration::from_secs(*wait)).await?;
            if found.is_empty() {
                println!("nothing found. Is `tbridge serve` running on the other side, and is the link up? (`tbridge net status`)");
            }
            for f in found {
                println!("{:<22} {}:{}  via {} [{}]", f.hostname, f.ip, f.port, if f.iface.is_empty() { "?" } else { &f.iface }, f.link);
            }
        }
        Cmd::Info { peer } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            let rtt = c.ping().await?;
            let i = c.info().await?;
            let p = c.profile();
            println!("{} ({} {}, tbridge {})", i.hostname, i.os, i.arch, i.version);
            println!("  cpu      {} x {}", i.cpu_cores, i.cpu_brand);
            println!("  ram      {} free of {}", fmt_bytes(i.ram_available), fmt_bytes(i.ram_total));
            for g in &i.gpus {
                let vram = g.vram_total.map(fmt_bytes).unwrap_or_else(|| "?".into());
                println!("  gpu      {} ({}{})", g.name, vram, if g.unified_memory { ", unified memory" } else { "" });
            }
            println!("  ram pool {} used of {}", fmt_bytes(i.pool_used), fmt_bytes(i.pool_capacity));
            let s = &i.services;
            println!("  services files={} exec={} forward={} clipboard={} input={}", s.files, s.exec, s.forward, s.clipboard, s.input);
            println!("  link     {}  encrypted={}  rtt={:.0}µs  streams={} chunk={}  compress={}", c.kind(), c.conn.encrypted, rtt.as_secs_f64() * 1e6, p.streams, fmt_bytes(p.chunk as u64), p.compress);
        }
        Cmd::Ping { peer, n } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            for _ in 0..*n {
                println!("{:.0} µs", c.ping().await?.as_secs_f64() * 1e6);
            }
        }
        Cmd::Bench { peer, size } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            let bytes = parse_size(size)?;
            println!("link: {}  streams: {}  encrypted: {}", c.kind(), c.profile().streams, c.conn.encrypted);
            let (up, down, rtt) = c.bench(bytes).await?;
            println!("rtt     {:.0} µs", rtt.as_secs_f64() * 1e6);
            println!("upload  {}", fmt_rate(bytes, up));
            println!("download {}", fmt_rate(bytes, down));
        }
        Cmd::Ls { peer, path, recursive } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            for e in c.list(path, *recursive).await? {
                println!("{} {:>12}  {}", if e.is_dir { "d" } else { "-" }, if e.is_dir { "-".into() } else { fmt_bytes(e.size) }, e.path);
            }
        }
        Cmd::Put { peer, local, remote, recursive, streams } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            let st = streams.unwrap_or(c.profile().streams);
            let prog = Arc::new(Progress::default());
            let pt = progress_task(prog.clone());
            if local.is_dir() {
                if !*recursive {
                    bail!("{} is a directory (use -r)", local.display());
                }
                let r = sync::sync_once(&mut c, local, remote, &SyncOpts { mode: Mode::Push, delete: false, dry_run: false }, &prog).await?;
                pt.abort();
                eprintln!("\rdone: {} files, {} on the wire", r.pushed, fmt_bytes(r.bytes));
            } else {
                let name = local.file_name().ok_or_else(|| anyhow!("bad local path"))?.to_string_lossy().into_owned();
                let dest = if remote.is_empty() || remote.ends_with('/') { join_remote(remote, &name) } else { remote.clone() };
                let s = c.put_file(local, &dest, st, &prog).await?;
                pt.abort();
                print_stats("uploaded", &s);
            }
        }
        Cmd::Get { peer, remote, local, recursive, streams, no_verify } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            let st = streams.unwrap_or(c.profile().streams);
            let prog = Arc::new(Progress::default());
            let pt = progress_task(prog.clone());
            let is_dir = c.stat(remote).await?.map(|e| e.is_dir).unwrap_or(false) || remote.is_empty();
            if is_dir {
                if !*recursive {
                    bail!("{remote} is a directory (use -r)");
                }
                let r = sync::sync_once(&mut c, local, remote, &SyncOpts { mode: Mode::Pull, delete: false, dry_run: false }, &prog).await?;
                pt.abort();
                eprintln!("\rdone: {} files, {} on the wire", r.pulled, fmt_bytes(r.bytes));
            } else {
                let name = Path::new(remote).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_else(|| "download".into());
                let dest = if local.is_dir() { local.join(name) } else { local.clone() };
                let s = c.get_file(remote, &dest, st, !*no_verify, &prog).await?;
                pt.abort();
                print_stats("downloaded", &s);
            }
        }
        Cmd::Sync { peer, local, remote, mode, delete, dry_run, watch } => {
            let mut c = Client::connect(&opts(&cli, peer)?).await?;
            let so = SyncOpts { mode: *mode, delete: *delete, dry_run: *dry_run };
            loop {
                let prog = Arc::new(Progress::default());
                let r = sync::sync_once(&mut c, local, remote, &so, &prog).await?;
                if *dry_run {
                    r.plan.iter().for_each(|l| println!("{l}"));
                    println!("{} action(s) planned", r.plan.len());
                } else if r.pushed + r.pulled + r.deleted > 0 || watch.is_none() {
                    println!("pushed {} pulled {} deleted {}  ({} on the wire)", r.pushed, r.pulled, r.deleted, fmt_bytes(r.bytes));
                }
                match watch {
                    Some(s) if !*dry_run => tokio::time::sleep(Duration::from_secs(*s)).await,
                    _ => break,
                }
            }
        }
        Cmd::Exec { peer, interactive, shell, cwd, cmd } => {
            let c = Client::connect(&opts(&cli, peer)?).await?;
            let code = c.exec(&cmd[0], &cmd[1..], cwd.as_deref(), *shell, *interactive).await?;
            std::process::exit(code);
        }
        Cmd::Forward { peer, spec } => {
            let parts: Vec<&str> = spec.split(':').collect();
            let (bind, host, port) = match parts.as_slice() {
                [lp, h, rp] => (format!("127.0.0.1:{lp}"), h.to_string(), rp.parse::<u16>()?),
                [bh, lp, h, rp] => (format!("{bh}:{lp}"), h.to_string(), rp.parse::<u16>()?),
                _ => bail!("expected [bind_host:]local_port:remote_host:remote_port"),
            };
            Client::forward(opts(&cli, peer)?, bind, host, port).await?;
        }
        Cmd::Ram { cmd } => ram(&cli, cmd).await?,
        Cmd::Pool { cmd } => pool(&cli, cmd).await?,
        Cmd::Clip { peer } => {
            #[cfg(feature = "clipboard")]
            {
                let mut c = Client::connect(&opts(&cli, peer)?).await?;
                c.expect_ok(Msg::ClipSync).await?;
                let tbridge::net::Conn { rx, tx, .. } = c.conn;
                eprintln!("clipboard syncing with {peer} (Ctrl-C to stop)");
                tbridge::clipboard::run(rx.pump(), tx).await?;
            }
            #[cfg(not(feature = "clipboard"))]
            {
                let _ = peer;
                bail!("built without clipboard support: cargo build --release --features clipboard");
            }
        }
        Cmd::Input { peer } => {
            #[cfg(feature = "input")]
            {
                let mut c = Client::connect(&opts(&cli, peer)?).await?;
                c.expect_ok(Msg::InputSync).await?;
                eprintln!("sharing keyboard/mouse with {peer}. ScrollLock toggles local/remote.");
                tbridge::input::capture(c.conn.tx).await?;
            }
            #[cfg(not(feature = "input"))]
            {
                let _ = peer;
                bail!("built without input sharing: cargo build --release --features input");
            }
        }
        Cmd::Gui { port, no_open } => {
            tbridge::gui::run(load_key(&cli).ok(), !cli.insecure_no_encrypt, *port, !*no_open).await?;
        }
        Cmd::Net { cmd } => match cmd {
            NetCmd::Status => netsetup::print_status(),
            NetCmd::Setup { iface, cidr, apply } => netsetup::run_setup(iface, cidr, *apply)?,
        },
    }
    Ok(())
}

async fn ram(cli: &Cli, cmd: &RamCmd) -> Result<()> {
    match cmd {
        RamCmd::Ls { peer } => {
            let mut c = Client::connect(&opts(cli, peer)?).await?;
            let i = c.info().await?;
            println!("pool: {} used of {}", fmt_bytes(i.pool_used), fmt_bytes(i.pool_capacity));
            for b in c.mem_list().await? {
                println!("  #{:<6} {:>12}  {}", b.id, fmt_bytes(b.size), if b.persist { "persistent" } else { "session" });
            }
        }
        RamCmd::Alloc { peer, size } => {
            let mut c = Client::connect(&opts(cli, peer)?).await?;
            println!("{}", c.mem_alloc(parse_size(size)?, true).await?);
        }
        RamCmd::Put { peer, file } => {
            let mut c = Client::connect(&opts(cli, peer)?).await?;
            let data = tokio::fs::read(file).await?;
            let id = c.mem_alloc(data.len() as u64, true).await?;
            let chunk = c.profile().chunk;
            for (i, part) in data.chunks(chunk).enumerate() {
                c.mem_write(id, (i * chunk) as u64, part.to_vec()).await?;
            }
            println!("{id}");
        }
        RamCmd::Get { peer, id, out } => {
            let mut c = Client::connect(&opts(cli, peer)?).await?;
            let size = c.mem_list().await?.into_iter().find(|b| b.id == *id).ok_or_else(|| anyhow!("no such block"))?.size;
            let chunk = c.profile().chunk as u64;
            let mut buf = Vec::with_capacity(size as usize);
            let mut o = 0;
            while o < size {
                let l = chunk.min(size - o);
                buf.extend(c.mem_read(*id, o, l).await?);
                o += l;
            }
            tokio::fs::write(out, buf).await?;
        }
        RamCmd::Free { peer, id } => Client::connect(&opts(cli, peer)?).await?.mem_free(*id).await?,
        RamCmd::Bench { peer, size } => {
            let mut c = Client::connect(&opts(cli, peer)?).await?;
            let n = parse_size(size)?;
            let (w, r) = c.mem_bench(n).await?;
            println!("remote RAM write {}", fmt_rate(n, w));
            println!("remote RAM read  {}", fmt_rate(n, r));
            println!("(local DRAM is typically 20-100+ GB/s: remote RAM is a capacity tier, not a replacement)");
        }
    }
    Ok(())
}

async fn pool(cli: &Cli, cmd: &PoolCmd) -> Result<()> {
    match cmd {
        PoolCmd::Nodes { peers } => {
            println!("{:<22} {:<8} {:<10} {:>6} {:>12} {:<12} {}", "HOST", "OS", "ARCH", "CORES", "RAM FREE", "LINK", "GPU");
            for p in peers {
                match node(cli, p).await {
                    Ok((i, kind)) => {
                        let gpu = i.gpus.iter().map(|g| format!("{} ({})", g.name, if g.unified_memory { "unified".into() } else { g.vram_total.map(fmt_bytes).unwrap_or_else(|| "?".into()) })).collect::<Vec<_>>().join(", ");
                        println!("{:<22} {:<8} {:<10} {:>6} {:>12} {:<12} {}", i.hostname, i.os, i.arch, i.cpu_cores, fmt_bytes(i.ram_available), kind.to_string().replace("Thunderbolt ", "TB"), gpu);
                    }
                    Err(e) => println!("{p:<22} unreachable: {e:#}"),
                }
            }
        }
        PoolCmd::Run { peer, need_gpu, min_ram, os, arch, host, shell, cmd } => {
            let f = tbridge::pool::Filter { need_gpu: *need_gpu, min_ram: parse_size(min_ram)?, os: os.clone(), arch: arch.clone(), host: host.clone() };
            let mut addrs = vec![];
            let mut infos = vec![];
            for p in peer {
                if let Ok((i, _)) = node(cli, p).await {
                    addrs.push(p.clone());
                    infos.push(i);
                }
            }
            let k = tbridge::pool::pick(&infos, &f).ok_or_else(|| anyhow!("no peer satisfies the constraints (exec enabled, GPU, min RAM, --os/--arch/--host); run `tbridge pool nodes <peers>` to see what is available"))?;
            eprintln!("placing on {} ({})", infos[k].hostname, addrs[k]);
            let c = Client::connect(&opts(cli, &addrs[k])?).await?;
            std::process::exit(c.exec(&cmd[0], &cmd[1..], None, *shell, false).await?);
        }
    }
    Ok(())
}

async fn node(cli: &Cli, peer: &str) -> Result<(NodeInfo, LinkKind)> {
    let o = opts(cli, peer)?;
    let mut c = tokio::time::timeout(Duration::from_secs(5), Client::connect(&o)).await.map_err(|_| anyhow!("timeout"))??;
    let i = c.info().await?;
    Ok((i, c.kind()))
}
