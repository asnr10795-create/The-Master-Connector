//! The daemon: accepts authenticated connections and serves files, exec, RAM pool, tunnels...
use crate::fsops::{self, safe_join, PART_EXT};
use crate::link::{self, LinkKind};
use crate::net::{self, Conn, Tx};
use crate::pool::{self, MemPool};
use crate::proto::*;
use anyhow::{bail, Result};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::sync::mpsc;
use walkdir::WalkDir;

#[derive(Clone)]
pub struct ServerConfig {
    pub root: PathBuf,
    pub key: Vec<u8>,
    pub encrypt: bool,
    pub services: Services,
    pub pool_capacity: u64,
    /// "host:port" entries, `host:*`, or `*`. Empty = loopback only.
    pub forward_allow: Vec<String>,
    pub link: LinkKind,
    pub id: String,
}

static CONN_IDS: AtomicU64 = AtomicU64::new(1);

pub struct Shared {
    pub cfg: ServerConfig,
    pub pool: Mutex<MemPool>,
}

pub async fn serve(listener: TcpListener, cfg: ServerConfig) -> Result<()> {
    std::fs::create_dir_all(&cfg.root)?;
    let shared = Arc::new(Shared { pool: Mutex::new(MemPool::new(cfg.pool_capacity)), cfg });
    loop {
        let (sock, peer) = listener.accept().await?;
        let sh = shared.clone();
        tokio::spawn(async move {
            if let Err(e) = handle(sock, sh).await {
                tracing::debug!(%peer, "connection ended: {e:#}");
            }
        });
    }
}

async fn handle(sock: TcpStream, sh: Arc<Shared>) -> Result<()> {
    let peer = sock.peer_addr()?;
    let kind = link::resolve(sh.cfg.link, peer.ip());
    let prof = kind.profile();
    link::tune(&sock, &prof);
    let conn = tokio::time::timeout(Duration::from_secs(10), net::handshake(sock, &sh.cfg.key, false, sh.cfg.encrypt, kind, prof)).await??;
    tracing::info!(%peer, link = %kind, encrypted = conn.encrypted, "peer connected");
    let mut s = Session { sh: sh.clone(), id: CONN_IDS.fetch_add(1, Ordering::Relaxed), wfile: None, werr: None };
    let r = s.run(conn).await;
    sh.pool.lock().unwrap().free_owner(s.id);
    r
}

struct Session {
    sh: Arc<Shared>,
    id: u64,
    wfile: Option<Arc<std::fs::File>>,
    werr: Option<String>,
}

fn blocking_err<T>(r: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    r.map_err(|e| anyhow::anyhow!("task failed: {e}"))?
}

impl Session {
    fn root(&self) -> &Path {
        &self.sh.cfg.root
    }

    fn need_files(&self) -> Result<()> {
        if !self.sh.cfg.services.files {
            bail!("file service disabled on this node");
        }
        Ok(())
    }

    async fn run(&mut self, mut conn: Conn) -> Result<()> {
        loop {
            let Some(msg) = conn.rx.recv_opt().await? else { return Ok(()) };
            // Streaming / duplex messages first (they need the connection itself).
            match msg {
                Msg::ReadRange { path, offset, len, chunk } => {
                    if let Err(e) = self.read_range(&mut conn.tx, &path, offset, len, chunk as usize).await {
                        conn.tx.send(&Msg::Err(e.to_string())).await?;
                    }
                    continue;
                }
                Msg::BenchDown { bytes, chunk } => {
                    let buf = crate::util::random_buf(chunk as usize);
                    let mut left = bytes;
                    while left > 0 {
                        let n = left.min(chunk as u64) as usize;
                        conn.tx.send(&Msg::Blob(buf[..n].to_vec())).await?;
                        left -= n as u64;
                    }
                    conn.tx.send(&Msg::RangeEnd).await?;
                    continue;
                }
                Msg::Exec { program, args, cwd, shell } => {
                    if !self.sh.cfg.services.exec {
                        conn.tx.send(&Msg::Err("exec service disabled (start serve with --allow-exec)".into())).await?;
                        continue;
                    }
                    let Conn { rx, tx, .. } = conn;
                    return self.do_exec(rx.pump(), tx, program, args, cwd, shell).await;
                }
                Msg::Forward { host, port } => {
                    if !self.forward_allowed(&host, port) {
                        conn.tx.send(&Msg::Err(format!("forward to {host}:{port} not allowed (see --allow-forward)"))).await?;
                        continue;
                    }
                    let tcp = match TcpStream::connect((host.as_str(), port)).await {
                        Ok(t) => t,
                        Err(e) => {
                            conn.tx.send(&Msg::Err(format!("connect {host}:{port}: {e}"))).await?;
                            continue;
                        }
                    };
                    let _ = tcp.set_nodelay(true);
                    conn.tx.send(&Msg::Ok).await?;
                    let Conn { rx, tx, .. } = conn;
                    return duplex(tcp, rx.pump(), tx).await;
                }
                Msg::ClipSync => {
                    #[cfg(feature = "clipboard")]
                    if self.sh.cfg.services.clipboard {
                        conn.tx.send(&Msg::Ok).await?;
                        let Conn { rx, tx, .. } = conn;
                        return crate::clipboard::run(rx.pump(), tx).await;
                    }
                    conn.tx.send(&Msg::Err("clipboard service unavailable (build with --features clipboard and serve --allow-clipboard)".into())).await?;
                    continue;
                }
                Msg::InputSync => {
                    #[cfg(feature = "input")]
                    if self.sh.cfg.services.input {
                        conn.tx.send(&Msg::Ok).await?;
                        let Conn { rx, .. } = conn;
                        return crate::input::inject(rx.pump()).await;
                    }
                    conn.tx.send(&Msg::Err("input service unavailable (build with --features input and serve --allow-input)".into())).await?;
                    continue;
                }
                Msg::Chunk { offset, data } => {
                    // pipelined, unacknowledged; errors are reported at StreamEnd
                    if self.werr.is_none() {
                        match self.wfile.clone() {
                            Some(f) => {
                                let r = tokio::task::spawn_blocking(move || fsops::write_all_at(&f, &data, offset)).await;
                                if let Ok(Err(e)) | Err(e) = r.map_err(|e| std::io::Error::other(e.to_string())) {
                                    self.werr = Some(e.to_string());
                                }
                            }
                            None => self.werr = Some("no WriteStream open".into()),
                        }
                    }
                    continue;
                }
                Msg::Blob(_) => continue, // BenchUp payload: discard
                other => {
                    let reply = match self.dispatch(other).await {
                        Ok(m) => m,
                        Err(e) => Msg::Err(format!("{e:#}")),
                    };
                    conn.tx.send(&reply).await?;
                }
            }
        }
    }

    async fn dispatch(&mut self, msg: Msg) -> Result<Msg> {
        match msg {
            Msg::Ping(n) => Ok(Msg::Pong(n)),
            Msg::Info => {
                let sh = self.sh.clone();
                let info = tokio::time::timeout(
                    Duration::from_secs(5),
                    tokio::task::spawn_blocking(move || {
                        let pool = sh.pool.lock().unwrap();
                        pool::node_info(&sh.cfg.id, &sh.cfg.services, &pool)
                    }),
                )
                .await??;
                Ok(Msg::InfoReply(info))
            }
            Msg::BenchUp => Ok(Msg::Ok),
            Msg::StreamEnd => {
                let r = self.werr.take();
                self.wfile = None;
                match r {
                    Some(e) => bail!("write failed: {e}"),
                    None => Ok(Msg::Ok),
                }
            }
            Msg::List { path, recursive } => {
                self.need_files()?;
                let base = safe_join(self.root(), &path)?;
                Ok(Msg::Listing(blocking_err(tokio::task::spawn_blocking(move || list_dir(&base, recursive)).await)?))
            }
            Msg::Stat { path } => {
                self.need_files()?;
                let p = safe_join(self.root(), &path)?;
                Ok(Msg::StatReply(stat_entry(&p, &path)))
            }
            Msg::Mkdir { path } => {
                self.need_files()?;
                tokio::fs::create_dir_all(safe_join(self.root(), &path)?).await?;
                Ok(Msg::Ok)
            }
            Msg::Remove { path, recursive } => {
                self.need_files()?;
                if path.trim_matches(['/', '\\', '.']).is_empty() {
                    bail!("refusing to remove the share root");
                }
                let p = safe_join(self.root(), &path)?;
                let md = tokio::fs::symlink_metadata(&p).await?;
                if md.is_dir() {
                    if recursive { tokio::fs::remove_dir_all(&p).await? } else { tokio::fs::remove_dir(&p).await? }
                } else {
                    tokio::fs::remove_file(&p).await?;
                }
                Ok(Msg::Ok)
            }
            Msg::PutOpen { path, size } => {
                self.need_files()?;
                let fin = safe_join(self.root(), &path)?;
                if fin == self.root() {
                    bail!("bad path");
                }
                if let Some(parent) = fin.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                let tmp = fsops::part_path(&fin);
                tokio::task::spawn_blocking(move || -> Result<()> {
                    if !tmp.exists() && fin.is_file() {
                        std::fs::copy(&fin, &tmp)?; // existing file = delta basis
                    }
                    let f = std::fs::OpenOptions::new().create(true).write(true).truncate(false).open(&tmp)?;
                    f.set_len(size)?;
                    Ok(())
                })
                .await??;
                Ok(Msg::Ok)
            }
            Msg::BlockHashes { path, block, partial } => {
                self.need_files()?;
                let fin = safe_join(self.root(), &path)?;
                let p = if partial { fsops::part_path(&fin) } else { fin };
                let hashes = tokio::task::spawn_blocking(move || -> Result<Vec<[u8; 32]>> {
                    if !p.is_file() {
                        return Ok(vec![]);
                    }
                    Ok(fsops::hash_blocks(&p, block.max(4096) as usize)?.0)
                })
                .await??;
                Ok(Msg::Hashes(hashes))
            }
            Msg::HashFile { path } => {
                self.need_files()?;
                let p = safe_join(self.root(), &path)?;
                Ok(Msg::Hash(blocking_err(tokio::task::spawn_blocking(move || Ok(fsops::hash_file(&p)?)).await)?))
            }
            Msg::WriteStream { path } => {
                self.need_files()?;
                let tmp = fsops::part_path(&safe_join(self.root(), &path)?);
                let f = std::fs::OpenOptions::new().write(true).open(&tmp).map_err(|e| anyhow::anyhow!("open {}: {e} (PutOpen first)", tmp.display()))?;
                self.wfile = Some(Arc::new(f));
                self.werr = None;
                Ok(Msg::Ok)
            }
            Msg::PutFinish { path, size, mtime, hash } => {
                self.need_files()?;
                let fin = safe_join(self.root(), &path)?;
                let tmp = fsops::part_path(&fin);
                blocking_err(
                    tokio::task::spawn_blocking(move || -> Result<()> {
                        let md = std::fs::metadata(&tmp)?;
                        if md.len() != size {
                            bail!("size mismatch: have {} want {size}", md.len());
                        }
                        if fsops::hash_file(&tmp)? != hash {
                            bail!("checksum mismatch after transfer (partial file kept for resume)");
                        }
                        fsops::set_mtime(&tmp, mtime)?;
                        fsops::replace_file(&tmp, &fin)?;
                        Ok(())
                    })
                    .await,
                )?;
                Ok(Msg::Ok)
            }
            Msg::MemAlloc { size, persist } => {
                let id = self.sh.pool.lock().unwrap().alloc(size, persist, self.id).map_err(|e| anyhow::anyhow!(e))?;
                Ok(Msg::MemId(id))
            }
            Msg::MemWrite { id, offset, data } => {
                self.sh.pool.lock().unwrap().write(id, offset, &data).map_err(|e| anyhow::anyhow!(e))?;
                Ok(Msg::Ok)
            }
            Msg::MemRead { id, offset, len } => {
                Ok(Msg::MemData(self.sh.pool.lock().unwrap().read(id, offset, len).map_err(|e| anyhow::anyhow!(e))?))
            }
            Msg::MemFree { id } => {
                self.sh.pool.lock().unwrap().free(id).map_err(|e| anyhow::anyhow!(e))?;
                Ok(Msg::Ok)
            }
            Msg::MemList => Ok(Msg::MemListing(self.sh.pool.lock().unwrap().list())),
            _ => bail!("unexpected message"),
        }
    }

    async fn read_range(&self, tx: &mut Tx, path: &str, offset: u64, len: u64, chunk: usize) -> Result<()> {
        self.need_files()?;
        let p = safe_join(self.root(), path)?;
        let f = Arc::new(std::fs::File::open(&p)?);
        let chunk = chunk.clamp(4096, 16 << 20);
        let (qtx, mut qrx) = mpsc::channel::<std::io::Result<Vec<u8>>>(4);
        // reader thread overlaps disk reads with network sends
        tokio::task::spawn_blocking(move || {
            let (mut off, end) = (offset, offset + len);
            while off < end {
                let n = (end - off).min(chunk as u64) as usize;
                match fsops::read_at_vec(&f, off, n) {
                    Ok(d) if d.is_empty() => break,
                    Ok(d) => {
                        off += d.len() as u64;
                        if qtx.blocking_send(Ok(d)).is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        let _ = qtx.blocking_send(Err(e));
                        return;
                    }
                }
            }
        });
        let mut off = offset;
        while let Some(r) = qrx.recv().await {
            let data = r?;
            let n = data.len() as u64;
            tx.send(&Msg::Chunk { offset: off, data }).await?;
            off += n;
        }
        tx.send(&Msg::RangeEnd).await?;
        Ok(())
    }

    fn forward_allowed(&self, host: &str, port: u16) -> bool {
        let allow = &self.sh.cfg.forward_allow;
        if !self.sh.cfg.services.forward {
            return false;
        }
        if allow.is_empty() {
            return matches!(host, "127.0.0.1" | "localhost" | "::1");
        }
        allow.iter().any(|a| a == "*" || a == &format!("{host}:{port}") || a == &format!("{host}:*"))
    }

    async fn do_exec(&self, mut pump: mpsc::Receiver<Result<Msg>>, mut tx: Tx, program: String, args: Vec<String>, cwd: Option<String>, shell: bool) -> Result<()> {
        let dir = match cwd {
            Some(c) => safe_join(self.root(), &c)?,
            None => self.root().to_path_buf(),
        };
        let mut cmd = build_command(&program, &args, shell);
        cmd.current_dir(dir).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                tx.send(&Msg::Err(format!("spawn failed: {e}"))).await?;
                return Ok(());
            }
        };
        tracing::info!(%program, "exec");
        tx.send(&Msg::Ok).await?;
        let mut stdin_tx: Option<mpsc::UnboundedSender<Vec<u8>>> = None;
        if let Some(mut si) = child.stdin.take() {
            let (itx, mut irx) = mpsc::unbounded_channel::<Vec<u8>>();
            stdin_tx = Some(itx);
            tokio::spawn(async move {
                while let Some(d) = irx.recv().await {
                    if si.write_all(&d).await.is_err() {
                        break;
                    }
                }
            });
        }
        let mut so = child.stdout.take().unwrap();
        let mut se = child.stderr.take().unwrap();
        let (mut so_open, mut se_open) = (true, true);
        let (mut b1, mut b2) = (vec![0u8; 32 * 1024], vec![0u8; 32 * 1024]);
        let status = loop {
            tokio::select! {
                r = so.read(&mut b1), if so_open => match r {
                    Ok(0) | Err(_) => so_open = false,
                    Ok(n) => tx.send(&Msg::ExecOut { stderr: false, data: b1[..n].to_vec() }).await?,
                },
                r = se.read(&mut b2), if se_open => match r {
                    Ok(0) | Err(_) => se_open = false,
                    Ok(n) => tx.send(&Msg::ExecOut { stderr: true, data: b2[..n].to_vec() }).await?,
                },
                m = pump.recv() => match m {
                    Some(Ok(Msg::ExecStdin(d))) => { if let Some(s) = stdin_tx.as_ref() { let _ = s.send(d); } }
                    Some(Ok(Msg::ExecStdinEof)) => { stdin_tx = None; }
                    Some(Ok(_)) => {}
                    _ => { let _ = child.kill().await; return Ok(()); }
                },
                st = child.wait(), if !so_open && !se_open => break st?,
            }
        };
        tx.send(&Msg::ExecExit(status.code().unwrap_or(-1))).await?;
        Ok(())
    }
}

fn build_command(program: &str, args: &[String], shell: bool) -> Command {
    if shell {
        let line = std::iter::once(program.to_string()).chain(args.iter().cloned()).collect::<Vec<_>>().join(" ");
        #[cfg(windows)]
        {
            let mut c = Command::new("cmd");
            c.args(["/C", &line]);
            return c;
        }
        #[cfg(not(windows))]
        {
            let mut c = Command::new("sh");
            c.args(["-c", &line]);
            return c;
        }
    }
    let mut c = Command::new(program);
    c.args(args);
    c
}

/// Bidirectional TCP <-> framed-tunnel copy with proper half-close.
/// The two directions run independently: a write that blocks in one direction (peer not reading)
/// must never stop us from reading in the other, otherwise both ends can deadlock once the socket
/// buffers fill (smaller buffers on Windows hit this much sooner than Linux loopback).
pub async fn duplex(tcp: TcpStream, mut pump: mpsc::Receiver<Result<Msg>>, mut tx: Tx) -> Result<()> {
    let (mut tr, mut tw) = tcp.into_split();
    // local socket -> peer
    let mut up = Box::pin(async move {
        let mut buf = vec![0u8; 256 * 1024];
        loop {
            let n = tr.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                tx.send(&Msg::Eof).await?;
                return Ok::<(), anyhow::Error>(());
            }
            tx.send(&Msg::Data(buf[..n].to_vec())).await?;
        }
    });
    // peer -> local socket. Returns true when the peer finished gracefully (Eof).
    let mut down = Box::pin(async move {
        loop {
            match pump.recv().await {
                Some(Ok(Msg::Data(d))) => {
                    if tw.write_all(&d).await.is_err() {
                        return false;
                    }
                }
                Some(Ok(Msg::Eof)) => {
                    let _ = tw.shutdown().await;
                    return true;
                }
                Some(Ok(_)) => {}
                _ => return false,
            }
        }
    });
    tokio::select! {
        r = &mut up => { r?; down.await; }
        graceful = &mut down => { if graceful { up.await?; } }
    }
    Ok(())
}

fn stat_entry(p: &Path, rel: &str) -> Option<Entry> {
    let md = std::fs::symlink_metadata(p).ok()?;
    if md.file_type().is_symlink() {
        return None;
    }
    Some(Entry { path: rel.to_string(), is_dir: md.is_dir(), size: if md.is_dir() { 0 } else { md.len() }, mtime: crate::util::unix_mtime(&md) })
}

fn list_dir(base: &Path, recursive: bool) -> Result<Vec<Entry>> {
    if !base.is_dir() {
        bail!("not a directory: {}", base.display());
    }
    let mut v = vec![];
    for e in WalkDir::new(base).min_depth(1).max_depth(if recursive { usize::MAX } else { 1 }).follow_links(false) {
        let e = e?;
        let md = e.metadata()?;
        if md.file_type().is_symlink() {
            continue;
        }
        let rel = e.path().strip_prefix(base)?.to_string_lossy().replace('\\', "/");
        if rel.ends_with(PART_EXT) {
            continue;
        }
        v.push(Entry { path: rel, is_dir: md.is_dir(), size: if md.is_dir() { 0 } else { md.len() }, mtime: crate::util::unix_mtime(&md) });
    }
    Ok(v)
}
