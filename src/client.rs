//! Client side: connect to a peer and use its services.
use crate::fsops;
use crate::link::{self, LinkKind, Profile};
use crate::net::{self, Conn};
use crate::proto::*;
use crate::server::duplex;
use crate::util;
use anyhow::{anyhow, bail, Context, Result};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

#[derive(Clone)]
pub struct ConnectOpts {
    /// host[:port]
    pub addr: String,
    pub key: Vec<u8>,
    pub encrypt: bool,
    pub link: LinkKind,
}

#[derive(Default)]
pub struct Progress {
    pub done: AtomicU64,
    pub total: AtomicU64,
}

#[derive(Default, Clone, Debug)]
pub struct XferStats {
    pub bytes_total: u64,
    pub bytes_sent: u64,
    pub secs: f64,
}

pub struct Client {
    pub conn: Conn,
    pub opts: ConnectOpts,
}

pub fn with_port(addr: &str) -> String {
    if addr.parse::<std::net::SocketAddr>().is_ok() || addr.rsplit_once(':').map_or(false, |(_, p)| p.parse::<u16>().is_ok()) {
        addr.to_string()
    } else {
        format!("{addr}:{DEFAULT_PORT}")
    }
}

impl Client {
    pub async fn connect(opts: &ConnectOpts) -> Result<Client> {
        let target = with_port(&opts.addr);
        let addr = tokio::net::lookup_host(&target)
            .await
            .with_context(|| format!("resolve {target}"))?
            .min_by_key(|a| a.is_ipv6()) // prefer IPv4
            .ok_or_else(|| anyhow!("no address for {target}"))?;
        let sock = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow!("connect to {addr} timed out"))?
            .with_context(|| format!("connect {addr}"))?;
        let kind = link::resolve(opts.link, addr.ip());
        let prof = kind.profile();
        link::tune(&sock, &prof);
        let conn = tokio::time::timeout(Duration::from_secs(10), net::handshake(sock, &opts.key, true, opts.encrypt, kind, prof))
            .await
            .map_err(|_| anyhow!("handshake timed out"))??;
        Ok(Client { conn, opts: opts.clone() })
    }

    pub fn profile(&self) -> Profile {
        self.conn.profile
    }
    pub fn kind(&self) -> LinkKind {
        self.conn.kind
    }

    pub async fn request(&mut self, m: Msg) -> Result<Msg> {
        self.conn.send(&m).await?;
        match self.conn.recv().await? {
            Msg::Err(e) => bail!("{e}"),
            r => Ok(r),
        }
    }
    pub async fn expect_ok(&mut self, m: Msg) -> Result<()> {
        match self.request(m).await? {
            Msg::Ok => Ok(()),
            _ => bail!("unexpected reply"),
        }
    }

    pub async fn info(&mut self) -> Result<NodeInfo> {
        match self.request(Msg::Info).await? {
            Msg::InfoReply(i) => Ok(i),
            _ => bail!("unexpected reply"),
        }
    }

    pub async fn ping(&mut self) -> Result<Duration> {
        let t = Instant::now();
        match self.request(Msg::Ping(1)).await? {
            Msg::Pong(_) => Ok(t.elapsed()),
            _ => bail!("unexpected reply"),
        }
    }

    pub async fn list(&mut self, path: &str, recursive: bool) -> Result<Vec<Entry>> {
        match self.request(Msg::List { path: path.into(), recursive }).await? {
            Msg::Listing(v) => Ok(v),
            _ => bail!("unexpected reply"),
        }
    }
    pub async fn stat(&mut self, path: &str) -> Result<Option<Entry>> {
        match self.request(Msg::Stat { path: path.into() }).await? {
            Msg::StatReply(e) => Ok(e),
            _ => bail!("unexpected reply"),
        }
    }
    pub async fn mkdir(&mut self, path: &str) -> Result<()> {
        self.expect_ok(Msg::Mkdir { path: path.into() }).await
    }
    pub async fn remove(&mut self, path: &str, recursive: bool) -> Result<()> {
        self.expect_ok(Msg::Remove { path: path.into(), recursive }).await
    }

    // ------------------------------------------------------------ file transfer

    /// Upload one file. Only blocks whose hash differs from what the peer already has are sent
    /// (resume + delta). `streams` parallel connections carry the data.
    pub async fn put_file(&mut self, local: &Path, remote: &str, streams: usize, prog: &Arc<Progress>) -> Result<XferStats> {
        let t0 = Instant::now();
        let md = tokio::fs::metadata(local).await.with_context(|| format!("stat {}", local.display()))?;
        if !md.is_file() {
            bail!("{} is not a regular file", local.display());
        }
        let size = md.len();
        let mtime = util::unix_mtime(&md);
        let block = self.profile().hash_block;
        self.expect_ok(Msg::PutOpen { path: remote.into(), size }).await?;

        let lp = local.to_owned();
        let local_task = tokio::task::spawn_blocking(move || fsops::hash_blocks(&lp, block as usize));
        let remote_hashes = match self.request(Msg::BlockHashes { path: remote.into(), block, partial: true }).await? {
            Msg::Hashes(h) => h,
            _ => bail!("unexpected reply"),
        };
        let (local_hashes, full) = local_task.await??;

        let ranges = fsops::dirty_ranges(&local_hashes, &remote_hashes, block as u64, size);
        let chunk = self.profile().chunk as u64;
        let mut items = VecDeque::new();
        for (s, e) in ranges {
            let mut o = s;
            while o < e {
                let l = chunk.min(e - o);
                items.push_back((o, l));
                o += l;
            }
        }
        let sent: u64 = items.iter().map(|i| i.1).sum();
        prog.total.fetch_add(size, Ordering::Relaxed);
        prog.done.fetch_add(size - sent, Ordering::Relaxed);

        if !items.is_empty() {
            let n = streams.max(1).min(items.len());
            let q = Arc::new(Mutex::new(items));
            let file = Arc::new(std::fs::File::open(local)?);
            let mut set = JoinSet::new();
            for _ in 0..n {
                set.spawn(put_worker(self.opts.clone(), q.clone(), file.clone(), remote.to_string(), prog.clone()));
            }
            while let Some(r) = set.join_next().await {
                r??;
            }
        }
        self.expect_ok(Msg::PutFinish { path: remote.into(), size, mtime, hash: full }).await?;
        Ok(XferStats { bytes_total: size, bytes_sent: sent, secs: t0.elapsed().as_secs_f64() })
    }

    /// Download one file with the same resume/delta behaviour.
    pub async fn get_file(&mut self, remote: &str, local: &Path, streams: usize, verify: bool, prog: &Arc<Progress>) -> Result<XferStats> {
        let t0 = Instant::now();
        let st = self.stat(remote).await?.ok_or_else(|| anyhow!("remote file not found: {remote}"))?;
        if st.is_dir {
            bail!("{remote} is a directory (use -r)");
        }
        let size = st.size;
        if let Some(p) = local.parent() {
            tokio::fs::create_dir_all(p).await?;
        }
        let tmp = fsops::part_path(local);
        {
            let (l, t) = (local.to_owned(), tmp.clone());
            tokio::task::spawn_blocking(move || -> Result<()> {
                if !t.exists() && l.is_file() {
                    std::fs::copy(&l, &t)?;
                }
                let f = std::fs::OpenOptions::new().create(true).write(true).truncate(false).open(&t)?;
                f.set_len(size)?;
                Ok(())
            })
            .await??;
        }
        let block = self.profile().hash_block;
        let t = tmp.clone();
        let local_task = tokio::task::spawn_blocking(move || fsops::hash_blocks(&t, block as usize));
        let remote_hashes = match self.request(Msg::BlockHashes { path: remote.into(), block, partial: false }).await? {
            Msg::Hashes(h) => h,
            _ => bail!("unexpected reply"),
        };
        let (local_hashes, _) = local_task.await??;
        // Here the *remote* is the source: a block is dirty if our copy differs.
        let ranges = fsops::dirty_ranges(&remote_hashes, &local_hashes, block as u64, size);
        let rng = (self.profile().chunk as u64) * 4;
        let mut items = VecDeque::new();
        for (s, e) in ranges {
            let mut o = s;
            while o < e {
                let l = rng.min(e - o);
                items.push_back((o, l));
                o += l;
            }
        }
        let want: u64 = items.iter().map(|i| i.1).sum();
        prog.total.fetch_add(size, Ordering::Relaxed);
        prog.done.fetch_add(size - want, Ordering::Relaxed);

        if !items.is_empty() {
            let n = streams.max(1).min(items.len());
            let q = Arc::new(Mutex::new(items));
            let file = Arc::new(std::fs::OpenOptions::new().write(true).open(&tmp)?);
            let mut set = JoinSet::new();
            for _ in 0..n {
                set.spawn(get_worker(self.opts.clone(), q.clone(), file.clone(), remote.to_string(), prog.clone()));
            }
            while let Some(r) = set.join_next().await {
                r??;
            }
        }
        if verify {
            let t = tmp.clone();
            let lh = tokio::task::spawn_blocking(move || fsops::hash_file(&t));
            let rh = match self.request(Msg::HashFile { path: remote.into() }).await? {
                Msg::Hash(h) => h,
                _ => bail!("unexpected reply"),
            };
            if lh.await?? != rh {
                bail!("checksum mismatch for {remote} (partial file kept for resume)");
            }
        }
        let (t, l, m) = (tmp.clone(), local.to_owned(), st.mtime);
        tokio::task::spawn_blocking(move || -> Result<()> {
            fsops::set_mtime(&t, m)?;
            fsops::replace_file(&t, &l)?;
            Ok(())
        })
        .await??;
        Ok(XferStats { bytes_total: size, bytes_sent: want, secs: t0.elapsed().as_secs_f64() })
    }

    // ------------------------------------------------------------ exec / tunnel

    /// Run a command on the peer, streaming output to our stdout/stderr. Returns its exit code.
    pub async fn exec(self, program: &str, args: &[String], cwd: Option<&str>, shell: bool, forward_stdin: bool) -> Result<i32> {
        use std::io::Write;
        self.exec_with(program, args, cwd, shell, forward_stdin, |is_err, d| {
            if is_err {
                let _ = std::io::stderr().write_all(d);
            } else {
                let mut o = std::io::stdout();
                let _ = o.write_all(d);
                let _ = o.flush();
            }
        })
        .await
    }

    /// Like `exec`, but output goes to `on_out(is_stderr, bytes)` (used by the GUI).
    pub async fn exec_with<F: FnMut(bool, &[u8])>(mut self, program: &str, args: &[String], cwd: Option<&str>, shell: bool, forward_stdin: bool, mut on_out: F) -> Result<i32> {
        self.expect_ok(Msg::Exec { program: program.into(), args: args.to_vec(), cwd: cwd.map(String::from), shell }).await?;
        let Conn { rx, mut tx, .. } = self.conn;
        let mut pump = rx.pump();
        let (stdin_tx, mut stdin_rx) = tokio::sync::mpsc::channel::<Option<Vec<u8>>>(8);
        if forward_stdin {
            tokio::spawn(async move {
                let mut si = tokio::io::stdin();
                let mut b = vec![0u8; 16 * 1024];
                loop {
                    match si.read(&mut b).await {
                        Ok(0) | Err(_) => {
                            let _ = stdin_tx.send(None).await;
                            break;
                        }
                        Ok(n) => {
                            if stdin_tx.send(Some(b[..n].to_vec())).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            });
        }
        let mut stdin_open = forward_stdin;
        loop {
            tokio::select! {
                m = pump.recv() => match m {
                    Some(Ok(Msg::ExecOut { stderr, data })) => on_out(stderr, &data),
                    Some(Ok(Msg::ExecExit(c))) => return Ok(c),
                    Some(Ok(Msg::Err(e))) => bail!("{e}"),
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err(e),
                    None => bail!("connection closed before the command finished"),
                },
                s = stdin_rx.recv(), if stdin_open => match s {
                    Some(Some(d)) => tx.send(&Msg::ExecStdin(d)).await?,
                    _ => { stdin_open = false; tx.send(&Msg::ExecStdinEof).await?; }
                },
            }
        }
    }

    /// Listen on `bind` locally; every accepted TCP connection is tunnelled to `host:port` as seen
    /// by the peer. Carries any TCP protocol (llama.cpp RPC, ssh, databases, ...) over the link.
    pub async fn forward(opts: ConnectOpts, bind: String, host: String, port: u16) -> Result<()> {
        let l = TcpListener::bind(&bind).await.with_context(|| format!("bind {bind}"))?;
        tracing::info!("forwarding {bind} -> {}:{host}:{port}", opts.addr);
        loop {
            let (sock, from) = l.accept().await?;
            let (opts, host) = (opts.clone(), host.clone());
            tokio::spawn(async move {
                let r: Result<()> = async {
                    let _ = sock.set_nodelay(true);
                    let mut c = Client::connect(&opts).await?;
                    c.expect_ok(Msg::Forward { host, port }).await?;
                    let Conn { rx, tx, .. } = c.conn;
                    duplex(sock, rx.pump(), tx).await
                }
                .await;
                if let Err(e) = r {
                    tracing::warn!(%from, "tunnel failed: {e:#}");
                }
            });
        }
    }

    // ------------------------------------------------------------ remote RAM

    pub async fn mem_alloc(&mut self, size: u64, persist: bool) -> Result<u64> {
        match self.request(Msg::MemAlloc { size, persist }).await? {
            Msg::MemId(i) => Ok(i),
            _ => bail!("unexpected reply"),
        }
    }
    pub async fn mem_write(&mut self, id: u64, offset: u64, data: Vec<u8>) -> Result<()> {
        self.expect_ok(Msg::MemWrite { id, offset, data }).await
    }
    pub async fn mem_read(&mut self, id: u64, offset: u64, len: u64) -> Result<Vec<u8>> {
        match self.request(Msg::MemRead { id, offset, len }).await? {
            Msg::MemData(d) => Ok(d),
            _ => bail!("unexpected reply"),
        }
    }
    pub async fn mem_free(&mut self, id: u64) -> Result<()> {
        self.expect_ok(Msg::MemFree { id }).await
    }
    pub async fn mem_list(&mut self) -> Result<Vec<MemBlockInfo>> {
        match self.request(Msg::MemList).await? {
            Msg::MemListing(v) => Ok(v),
            _ => bail!("unexpected reply"),
        }
    }

    /// Remote-RAM bandwidth: returns (write secs, read secs) for `size` bytes using parallel streams.
    pub async fn mem_bench(&mut self, size: u64) -> Result<(f64, f64)> {
        let id = self.mem_alloc(size, false).await?;
        let n = self.profile().streams.max(1) as u64;
        let chunk = self.profile().chunk as u64;
        let per = size.div_ceil(n);
        let buf = Arc::new(util::random_buf(chunk as usize));
        let run = |write: bool| {
            let opts = self.opts.clone();
            let buf = buf.clone();
            async move {
                let t = Instant::now();
                let mut set = JoinSet::new();
                for i in 0..n {
                    let (opts, buf) = (opts.clone(), buf.clone());
                    set.spawn(async move {
                        let mut c = Client::connect(&opts).await?;
                        // the pool block is owned by the allocating connection: persist-less blocks are
                        // addressable from any connection by id, so workers can share it.
                        let (start, end) = (i * per, ((i + 1) * per).min(size));
                        let mut o = start;
                        while o < end {
                            let l = chunk.min(end - o);
                            if write {
                                c.mem_write(id, o, buf[..l as usize].to_vec()).await?;
                            } else {
                                c.mem_read(id, o, l).await?;
                            }
                            o += l;
                        }
                        Ok::<_, anyhow::Error>(())
                    });
                }
                while let Some(r) = set.join_next().await {
                    r??;
                }
                Ok::<_, anyhow::Error>(t.elapsed().as_secs_f64())
            }
        };
        let w = run(true).await?;
        let r = run(false).await?;
        self.mem_free(id).await?;
        Ok((w, r))
    }

    // ------------------------------------------------------------ bench

    /// Raw link throughput with parallel streams: (up secs, down secs, rtt).
    pub async fn bench(&mut self, bytes: u64) -> Result<(f64, f64, Duration)> {
        let mut rtts = vec![];
        for _ in 0..5 {
            rtts.push(self.ping().await?);
        }
        rtts.sort();
        let rtt = rtts[rtts.len() / 2];
        let n = self.profile().streams.max(1) as u64;
        let chunk = self.profile().chunk;
        let per = bytes.div_ceil(n);
        let buf = Arc::new(util::random_buf(chunk));
        let mut secs = [0f64; 2];
        for (k, up) in [true, false].into_iter().enumerate() {
            let t = Instant::now();
            let mut set = JoinSet::new();
            for _ in 0..n {
                let (opts, buf) = (self.opts.clone(), buf.clone());
                set.spawn(async move {
                    let mut c = Client::connect(&opts).await?;
                    if up {
                        let mut left = per;
                        while left > 0 {
                            let l = left.min(chunk as u64) as usize;
                            c.conn.send(&Msg::Blob(buf[..l].to_vec())).await?;
                            left -= l as u64;
                        }
                        c.expect_ok(Msg::BenchUp).await?; // ordered after all blobs
                    } else {
                        c.conn.send(&Msg::BenchDown { bytes: per, chunk: chunk as u32 }).await?;
                        loop {
                            match c.conn.recv().await? {
                                Msg::Blob(_) => {}
                                Msg::RangeEnd => break,
                                Msg::Err(e) => bail!("{e}"),
                                _ => bail!("unexpected reply"),
                            }
                        }
                    }
                    Ok::<_, anyhow::Error>(())
                });
            }
            while let Some(r) = set.join_next().await {
                r??;
            }
            secs[k] = t.elapsed().as_secs_f64();
        }
        Ok((secs[0], secs[1], rtt))
    }
}

async fn put_worker(opts: ConnectOpts, q: Arc<Mutex<VecDeque<(u64, u64)>>>, file: Arc<std::fs::File>, remote: String, prog: Arc<Progress>) -> Result<()> {
    let mut c = Client::connect(&opts).await?;
    c.expect_ok(Msg::WriteStream { path: remote }).await?;
    let next = || q.lock().unwrap().pop_front();
    let read = |item: Option<(u64, u64)>| {
        item.map(|(off, len)| {
            let f = file.clone();
            tokio::task::spawn_blocking(move || fsops::read_at_vec(&f, off, len as usize).map(|d| (off, d)))
        })
    };
    let mut pending = read(next());
    while let Some(h) = pending.take() {
        let (off, data) = h.await??; // current block ready; start reading the next while we send
        pending = read(next());
        let n = data.len() as u64;
        c.conn.send(&Msg::Chunk { offset: off, data }).await?;
        prog.done.fetch_add(n, Ordering::Relaxed);
    }
    c.expect_ok(Msg::StreamEnd).await
}

async fn get_worker(opts: ConnectOpts, q: Arc<Mutex<VecDeque<(u64, u64)>>>, file: Arc<std::fs::File>, remote: String, prog: Arc<Progress>) -> Result<()> {
    let mut c = Client::connect(&opts).await?;
    let chunk = c.profile().chunk as u32;
    loop {
        let Some((off, len)) = q.lock().unwrap().pop_front() else { break };
        c.conn.send(&Msg::ReadRange { path: remote.clone(), offset: off, len, chunk }).await?;
        loop {
            match c.conn.recv().await? {
                Msg::Chunk { offset, data } => {
                    let n = data.len() as u64;
                    let f = file.clone();
                    tokio::task::spawn_blocking(move || fsops::write_all_at(&f, &data, offset)).await??;
                    prog.done.fetch_add(n, Ordering::Relaxed);
                }
                Msg::RangeEnd => break,
                Msg::Err(e) => bail!("{e}"),
                _ => bail!("unexpected reply"),
            }
        }
    }
    Ok(())
}

/// Helper used by the CLI: path of `name` inside `dir` as a protocol path (always '/').
pub fn join_remote(dir: &str, name: &str) -> String {
    let d = dir.trim_matches('/');
    if d.is_empty() { name.to_string() } else { format!("{d}/{name}") }
}

pub fn local_join(dir: &Path, rel: &str) -> PathBuf {
    let mut p = dir.to_path_buf();
    for c in rel.split('/').filter(|c| !c.is_empty()) {
        p.push(c);
    }
    p
}
