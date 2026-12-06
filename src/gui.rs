//! Local graphical interface: a small HTTP server bound to 127.0.0.1 that serves one page and a JSON API.
//! Protected by a random per-launch token (header `X-Token`) and a Host-header check, so other web
//! pages (CSRF / DNS rebinding) cannot drive it. The pairing key lives only in this process' memory.
use crate::client::{join_remote, ConnectOpts, Client, Progress};
use crate::link::{self, LinkKind};
use crate::pool::{self, Filter};
use crate::proto::NodeInfo;
use crate::sync::{sync_once, Mode, SyncOpts};
use crate::util::{fmt_bytes, fmt_rate, parse_size};
use crate::discovery;
use crate::proto::Services;
use crate::server::{self, ServerConfig};
use anyhow::{anyhow, Result};
use axum::extract::{Path as AxPath, Query, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PAGE: &str = include_str!("gui.html");

pub struct Job {
    id: u64,
    title: String,
    log: Mutex<Vec<u8>>,
    done: AtomicBool,
    ok: AtomicBool,
    prog: Arc<Progress>,
    result: Mutex<Option<Value>>,
    abort: Mutex<Option<tokio::task::AbortHandle>>,
    started: Instant,
}

impl Job {
    fn new(id: u64, title: String) -> Self {
        Job { id, title, log: Mutex::new(vec![]), done: AtomicBool::new(false), ok: AtomicBool::new(false), prog: Arc::new(Progress::default()), result: Mutex::new(None), abort: Mutex::new(None), started: Instant::now() }
    }
    fn raw(&self, b: &[u8]) {
        let mut l = self.log.lock().unwrap();
        l.extend_from_slice(b);
        if l.len() > 512 * 1024 {
            let cut = l.len() - 256 * 1024;
            l.drain(..cut);
        }
    }
    fn say(&self, s: &str) {
        self.raw(s.as_bytes());
        self.raw(b"\n");
    }
    fn summary(&self) -> Value {
        json!({
            "id": self.id, "title": self.title,
            "done": self.done.load(Ordering::Relaxed), "ok": self.ok.load(Ordering::Relaxed),
            "bytes_done": self.prog.done.load(Ordering::Relaxed), "bytes_total": self.prog.total.load(Ordering::Relaxed),
            "elapsed": self.started.elapsed().as_secs_f64(),
        })
    }
}

/// Settings of the in-app service (persisted in ~/.tbridge/app.json).
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub port: u16,
    pub root: String,
    pub allow_exec: bool,
    pub ram_gb: f64,
    pub autostart: bool,
}
impl Default for Settings {
    fn default() -> Self {
        Settings { port: crate::proto::DEFAULT_PORT, root: home().join("tbridge-share").to_string_lossy().into_owned(), allow_exec: false, ram_gb: 0.0, autostart: false }
    }
}

struct Running {
    tasks: Vec<tokio::task::AbortHandle>,
    port: u16,
}

pub struct Gui {
    server: Mutex<Option<Running>>,
    settings: Mutex<Settings>,
    dir: PathBuf,
    key: Mutex<Option<Vec<u8>>>,
    token: String,
    port: u16,
    encrypt: bool,
    jobs: Mutex<Vec<Arc<Job>>>,
    next: AtomicU64,
    store: PathBuf,
}

type St = State<Arc<Gui>>;
type ApiResult = Result<Json<Value>, ApiErr>;

pub struct ApiErr(StatusCode, String);
impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1, "need_key": self.0 == StatusCode::UNAUTHORIZED }))).into_response()
    }
}
impl<E: Into<anyhow::Error>> From<E> for ApiErr {
    fn from(e: E) -> Self {
        ApiErr(StatusCode::BAD_REQUEST, format!("{:#}", e.into()))
    }
}

fn home() -> PathBuf {
    std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")).map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."))
}

impl Gui {
    fn opts(&self, addr: &str, link: Option<&str>) -> Result<ConnectOpts, ApiErr> {
        let key = self.key.lock().unwrap().clone().ok_or_else(|| ApiErr(StatusCode::UNAUTHORIZED, "尚未設定配對金鑰".into()))?;
        let link = match link {
            Some(l) if !l.is_empty() => <LinkKind as clap::ValueEnum>::from_str(l, true).map_err(|e| anyhow!("{e}"))?,
            _ => LinkKind::Auto,
        };
        if addr.trim().is_empty() {
            return Err(anyhow!("未指定機器位址").into());
        }
        Ok(ConnectOpts { addr: addr.trim().to_string(), key, encrypt: self.encrypt, link })
    }

    fn start_job<Fut>(self: &Arc<Self>, title: String, mk: impl FnOnce(Arc<Job>) -> Fut) -> u64
    where
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let job = Arc::new(Job::new(id, title));
        let fut = mk(job.clone());
        {
            let mut jobs = self.jobs.lock().unwrap();
            jobs.push(job.clone());
            while jobs.len() > 60 {
                if let Some(pos) = jobs.iter().position(|j| j.done.load(Ordering::Relaxed)) {
                    jobs.remove(pos);
                } else {
                    break;
                }
            }
        }
        let j2 = job.clone();
        let h = tokio::spawn(async move {
            match fut.await {
                Ok(()) => j2.ok.store(true, Ordering::Relaxed),
                Err(e) => j2.say(&format!("錯誤：{e:#}")),
            }
            j2.done.store(true, Ordering::Relaxed);
        });
        *job.abort.lock().unwrap() = Some(h.abort_handle());
        id
    }

    fn key_file(&self) -> PathBuf {
        self.dir.join("key")
    }

    fn save_settings(&self) {
        let s = self.settings.lock().unwrap().clone();
        let _ = std::fs::create_dir_all(&self.dir);
        let _ = std::fs::write(self.dir.join("app.json"), serde_json::to_string_pretty(&s).unwrap_or_default());
    }

    fn stop_server(&self) {
        if let Some(r) = self.server.lock().unwrap().take() {
            for t in r.tasks {
                t.abort();
            }
        }
    }

    async fn start_server(self: &Arc<Self>) -> Result<()> {
        let s = self.settings.lock().unwrap().clone();
        let key = self.key.lock().unwrap().clone().ok_or_else(|| anyhow!("請先設定配對金鑰"))?;
        if s.root.trim().is_empty() {
            return Err(anyhow!("請指定要分享的資料夾"));
        }
        std::fs::create_dir_all(&s.root).map_err(|e| anyhow!("無法建立分享資料夾 {}：{e}", s.root))?;
        if self.server.lock().unwrap().is_some() {
            self.stop_server();
            tokio::time::sleep(Duration::from_millis(250)).await; // let the old listener close
        }
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", s.port)).await.map_err(|e| anyhow!("無法使用埠 {}：{e}（可能已有另一個 tbridge 在執行）", s.port))?;
        let port = listener.local_addr()?.port();
        let id = hex::encode(rand::random::<[u8; 6]>());
        let hostname = sysinfo::System::host_name().unwrap_or_default();
        let cfg = ServerConfig {
            root: PathBuf::from(&s.root),
            key,
            encrypt: self.encrypt,
            services: Services { files: true, exec: s.allow_exec, clipboard: false, input: false, forward: true },
            pool_capacity: (s.ram_gb.max(0.0) * 1073741824.0) as u64,
            forward_allow: vec![],
            link: LinkKind::Auto,
            id: id.clone(),
        };
        let h1 = tokio::spawn(async move {
            let _ = server::serve(listener, cfg).await;
        });
        let h2 = tokio::spawn(async move {
            let _ = discovery::respond(port, hostname, id).await;
        });
        *self.server.lock().unwrap() = Some(Running { tasks: vec![h1.abort_handle(), h2.abort_handle()], port });
        Ok(())
    }

    fn job(&self, id: u64) -> Option<Arc<Job>> {
        self.jobs.lock().unwrap().iter().find(|j| j.id == id).cloned()
    }
}

async fn connect(o: &ConnectOpts) -> Result<Client> {
    tokio::time::timeout(Duration::from_secs(8), Client::connect(o)).await.map_err(|_| anyhow!("連線逾時：{}", o.addr))?
}

// ------------------------------------------------------------------ guard

async fn guard(State(st): St, req: Request, next: Next) -> Response {
    let host_ok = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .map_or(false, |h| h == format!("127.0.0.1:{}", st.port) || h == format!("localhost:{}", st.port));
    let path = req.uri().path();
    let authed = if path.starts_with("/api/") {
        req.headers().get("x-token").and_then(|v| v.to_str().ok()) == Some(st.token.as_str())
    } else {
        req.uri().query().map_or(false, |q| q.split('&').any(|kv| kv == format!("t={}", st.token)))
    };
    if !host_ok || !authed {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    let mut r = next.run(req).await;
    let h = r.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert("x-frame-options", HeaderValue::from_static("DENY"));
    h.insert("content-security-policy", HeaderValue::from_static("default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src data:"));
    r
}

async fn index(State(st): St) -> Html<String> {
    Html(PAGE.replace("__TOKEN__", &st.token))
}

// ------------------------------------------------------------------ requests

#[derive(Deserialize)]
struct AddrReq {
    addr: String,
    #[serde(default)]
    link: Option<String>,
    #[serde(default)]
    path: String,
    #[serde(default)]
    id: u64,
    #[serde(default)]
    size: Option<String>,
}

#[derive(Deserialize)]
struct XferReq {
    addr: String,
    #[serde(default)]
    link: Option<String>,
    local: String,
    remote: String,
}

#[derive(Deserialize)]
struct SyncReq {
    addr: String,
    #[serde(default)]
    link: Option<String>,
    local: String,
    remote: String,
    mode: String,
    #[serde(default)]
    delete: bool,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    watch: u64,
}

#[derive(Deserialize)]
struct ExecReq {
    addr: String,
    #[serde(default)]
    link: Option<String>,
    command: String,
    #[serde(default = "yes")]
    shell: bool,
    #[serde(default)]
    cwd: Option<String>,
}
fn yes() -> bool {
    true
}

#[derive(Deserialize)]
struct PoolReq {
    peers: Vec<PoolPeer>,
    #[serde(default)]
    need_gpu: bool,
    #[serde(default)]
    min_ram_gb: f64,
    #[serde(default)]
    os: Option<String>,
    #[serde(default)]
    arch: Option<String>,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    command: String,
}
#[derive(Deserialize, Clone)]
struct PoolPeer {
    addr: String,
    #[serde(default)]
    link: Option<String>,
}

#[derive(Deserialize)]
struct LsQ {
    #[serde(default)]
    path: String,
    #[serde(default)]
    hidden: bool,
}

// ------------------------------------------------------------------ handlers

async fn status(State(st): St) -> ApiResult {
    Ok(Json(json!({
        "key_set": st.key.lock().unwrap().is_some(),
        "key_saved": st.key_file().exists(),
        "version": crate::proto::VERSION,
        "os": std::env::consts::OS, "arch": std::env::consts::ARCH,
        "hostname": sysinfo::System::host_name().unwrap_or_default(),
        "home": home().to_string_lossy(),
        "encrypt": st.encrypt,
    })))
}

async fn set_key(State(st): St, Json(v): Json<Value>) -> ApiResult {
    let k = v["key"].as_str().unwrap_or("").to_string();
    if k.len() < 8 {
        return Err(anyhow!("配對金鑰至少需要 8 個字元").into());
    }
    let remember = v["remember"].as_bool().unwrap_or(false);
    if remember {
        std::fs::create_dir_all(&st.dir)?;
        write_private(&st.key_file(), k.as_bytes())?;
    } else {
        let _ = std::fs::remove_file(st.key_file());
    }
    *st.key.lock().unwrap() = Some(k.into_bytes());
    // a running service must pick up the new key
    let running = st.server.lock().unwrap().is_some();
    if running {
        st.start_server().await?;
    }
    Ok(Json(json!({ "ok": true })))
}

fn write_private(path: &std::path::Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    o.open(path)?.write_all(data)?;
    Ok(())
}

async fn key_forget(State(st): St) -> ApiResult {
    let _ = std::fs::remove_file(st.key_file());
    Ok(Json(json!({ "ok": true })))
}

fn server_view(st: &Gui) -> Value {
    let running = st.server.lock().unwrap().as_ref().map(|r| r.port);
    let addrs: Vec<Value> = link::list_ifaces()
        .into_iter()
        .map(|i| json!({ "ip": i.ip.to_string(), "name": i.name, "link": i.kind.to_string(), "link_key": format!("{:?}", i.kind).to_lowercase() }))
        .collect();
    json!({ "running": running.is_some(), "port": running, "settings": st.settings.lock().unwrap().clone(), "addrs": addrs, "key_set": st.key.lock().unwrap().is_some() })
}

async fn server_get(State(st): St) -> ApiResult {
    let st2 = st.clone();
    Ok(Json(tokio::task::spawn_blocking(move || server_view(&st2)).await?))
}

async fn server_start(State(st): St, Json(s): Json<Settings>) -> ApiResult {
    if s.port == 0 {
        return Err(anyhow!("埠號不可為 0").into());
    }
    *st.settings.lock().unwrap() = s;
    st.save_settings();
    st.start_server().await?;
    let st2 = st.clone();
    Ok(Json(tokio::task::spawn_blocking(move || server_view(&st2)).await?))
}

async fn server_stop(State(st): St) -> ApiResult {
    st.stop_server();
    let st2 = st.clone();
    Ok(Json(tokio::task::spawn_blocking(move || server_view(&st2)).await?))
}

async fn server_save(State(st): St, Json(s): Json<Settings>) -> ApiResult {
    *st.settings.lock().unwrap() = s;
    st.save_settings();
    Ok(Json(json!({ "ok": true })))
}

async fn get_peers(State(st): St) -> ApiResult {
    let v = std::fs::read_to_string(&st.store).ok().and_then(|s| serde_json::from_str::<Value>(&s).ok()).unwrap_or_else(|| json!([]));
    Ok(Json(v))
}

async fn put_peers(State(st): St, Json(v): Json<Value>) -> ApiResult {
    if !v.is_array() {
        return Err(anyhow!("expected an array").into());
    }
    if let Some(d) = st.store.parent() {
        std::fs::create_dir_all(d)?;
    }
    std::fs::write(&st.store, serde_json::to_string_pretty(&v)?)?;
    Ok(Json(json!({ "ok": true })))
}

/// Step-by-step connection check so the user can see exactly where a link fails.
async fn diagnose_h(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    use tokio::net::TcpStream;
    let mut steps: Vec<Value> = vec![];
    let mut add = |name: &str, ok: bool, detail: String| steps.push(json!({ "name": name, "ok": ok, "detail": detail }));
    let target = crate::client::with_port(r.addr.trim());
    let local: Vec<std::net::Ipv4Addr> = tokio::task::spawn_blocking(link::list_ifaces).await?.into_iter().map(|i| i.ip).collect();
    let addr = match tokio::net::lookup_host(&target).await {
        Ok(it) => it.min_by_key(|a| a.is_ipv6()),
        Err(e) => {
            add("解析位址", false, format!("無法解析「{target}」：{e}。請確認位址沒有打錯。"));
            return Ok(Json(json!(steps)));
        }
    };
    let Some(addr) = addr else {
        add("解析位址", false, format!("找不到「{target}」的位址"));
        return Ok(Json(json!(steps)));
    };
    add("解析位址", true, addr.to_string());
    if let std::net::IpAddr::V4(v4) = addr.ip() {
        if v4.is_loopback() {
            // testing against this machine: nothing to check about subnets
        } else if local.contains(&v4) {
            add("是不是填成自己的 IP", false, format!("{v4} 是這台機器自己的位址。要填「另一台」機器的 IP。"));
            return Ok(Json(json!(steps)));
        }
        if !v4.is_loopback() {
        let same = local.iter().any(|l| l.octets()[..3] == v4.octets()[..3]);
        let mine = local.iter().filter(|l| !l.is_loopback()).map(|l| l.to_string()).collect::<Vec<_>>().join("、");
        add("同一個網段", same, if same { format!("本機 {mine}") } else { format!("本機位址：{mine}。對方 {v4} 看起來不在同一個網段，兩台可能不在同一個網路（或不同 Wi-Fi / VPN / 虛擬網卡）。") });
        }
    }
    let t = std::time::Instant::now();
    let sock = match tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr)).await {
        Err(_) => {
            add("連到對方的埠", false, format!("{addr} 5 秒內沒有回應。最常見原因：對方服務沒啟動、對方防火牆擋住（Windows 要放行 TCP 7420）、IP 填錯，或路由器開了「AP 隔離」。"));
            return Ok(Json(json!(steps)));
        }
        Ok(Err(e)) => {
            add("連到對方的埠", false, format!("被拒絕：{e}。對方的位址可以連到，但那個埠沒有 tbridge 在聽：請確認對方的「本機服務」已啟動、埠號相同。"));
            return Ok(Json(json!(steps)));
        }
        Ok(Ok(s)) => s,
    };
    add("連到對方的埠", true, format!("{addr}，{} ms", t.elapsed().as_millis()));
    drop(sock);
    let o = st.opts(&r.addr, r.link.as_deref());
    let o = match o {
        Ok(o) => o,
        Err(_) => {
            add("金鑰驗證", false, "這台還沒有設定配對金鑰".into());
            return Ok(Json(json!(steps)));
        }
    };
    match tokio::time::timeout(Duration::from_secs(12), async {
        let mut c = connect(&o).await?;
        let rtt = c.ping().await?;
        let info = c.info().await?;
        anyhow::Ok((rtt, info))
    })
    .await
    {
        Err(_) => add("金鑰驗證", false, "埠可以連上，但交握沒有完成（逾時）。對方可能不是 tbridge，或被其他軟體佔用了這個埠。".into()),
        Ok(Err(e)) => {
            let m = format!("{e:#}");
            let hint = if m.contains("wrong pairing key") || m.contains("authentication") { "兩台的配對金鑰不一樣。請兩邊都重新輸入同一組金鑰（用「顯示」確認），並在「本機服務」按停止再啟動。" } else { "" };
            add("金鑰驗證", false, format!("{m}。{hint}"));
        }
        Ok(Ok((rtt, info))) => {
            add("金鑰驗證", true, "金鑰相符，已加密連線".into());
            add("來回延遲", true, format!("{:.1} ms", rtt.as_secs_f64() * 1000.0));
            add("對方機器", true, format!("{} · {} · {}", info.hostname, info.os, info.arch));
        }
    }
    Ok(Json(json!(steps)))
}

async fn net_status() -> ApiResult {
    let v: Vec<Value> = tokio::task::spawn_blocking(link::list_ifaces)
        .await?
        .into_iter()
        .map(|i| json!({ "name": i.name, "ip": i.ip.to_string(), "link": i.kind.to_string(), "link_key": format!("{:?}", i.kind).to_lowercase(), "speed_mbps": i.speed_mbps, "note": i.note }))
        .collect();
    Ok(Json(json!(v)))
}

async fn discover_h() -> ApiResult {
    let found = discovery::discover(Duration::from_secs(2)).await?;
    Ok(Json(json!(found
        .into_iter()
        .map(|f| json!({ "hostname": f.hostname, "ip": f.ip.to_string(), "port": f.port, "link": f.link.to_string(), "iface": f.iface }))
        .collect::<Vec<_>>())))
}

async fn info_h(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let mut c = connect(&o).await?;
    let rtt = c.ping().await?;
    let info = c.info().await?;
    let p = c.profile();
    Ok(Json(json!({
        "info": info, "link": c.kind().to_string(), "link_key": format!("{:?}", c.kind()).to_lowercase(),
        "rtt_us": rtt.as_secs_f64() * 1e6, "encrypted": c.conn.encrypted,
        "streams": p.streams, "chunk": p.chunk, "compress": p.compress,
    })))
}

fn sort_entries(v: &mut [Value]) {
    v.sort_by(|a, b| {
        let (da, db) = (a["is_dir"].as_bool().unwrap_or(false), b["is_dir"].as_bool().unwrap_or(false));
        db.cmp(&da).then_with(|| a["name"].as_str().unwrap_or("").to_lowercase().cmp(&b["name"].as_str().unwrap_or("").to_lowercase()))
    });
}

async fn remote_ls(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let mut c = connect(&o).await?;
    let mut v: Vec<Value> = c.list(&r.path, false).await?.into_iter().map(|e| json!({ "name": e.path, "is_dir": e.is_dir, "size": e.size, "mtime": e.mtime })).collect();
    sort_entries(&mut v);
    Ok(Json(json!({ "path": r.path, "entries": v })))
}

async fn remote_mkdir(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let mut c = connect(&st.opts(&r.addr, r.link.as_deref())?).await?;
    c.mkdir(&r.path).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn remote_rm(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let mut c = connect(&st.opts(&r.addr, r.link.as_deref())?).await?;
    c.remove(&r.path, true).await?;
    Ok(Json(json!({ "ok": true })))
}

async fn local_ls(Query(q): Query<LsQ>) -> ApiResult {
    tokio::task::spawn_blocking(move || -> Result<Json<Value>> {
        #[cfg(windows)]
        if q.path == "::drives" {
            let v: Vec<Value> = (b'A'..=b'Z').map(|c| format!("{}:\\", c as char)).filter(|d| std::path::Path::new(d).exists()).map(|d| json!({ "name": d, "is_dir": true, "size": 0, "mtime": 0 })).collect();
            return Ok(Json(json!({ "path": "::drives", "parent": null, "sep": "\\", "entries": v })));
        }
        let p = if q.path.is_empty() { home() } else { PathBuf::from(&q.path) };
        let p = std::path::absolute(&p)?;
        let mut v = vec![];
        for e in std::fs::read_dir(&p)?.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if !q.hidden && name.starts_with('.') {
                continue;
            }
            let md = match std::fs::metadata(e.path()).or_else(|_| e.metadata()) {
                Ok(m) => m,
                Err(_) => continue,
            };
            v.push(json!({ "name": name, "is_dir": md.is_dir(), "size": if md.is_dir() { 0 } else { md.len() }, "mtime": crate::util::unix_mtime(&md) }));
        }
        sort_entries(&mut v);
        let parent = match p.parent() {
            Some(pp) => Some(pp.to_string_lossy().into_owned()),
            None if cfg!(windows) => Some("::drives".to_string()),
            None => None,
        };
        Ok(Json(json!({ "path": p.to_string_lossy(), "parent": parent, "sep": std::path::MAIN_SEPARATOR.to_string(), "entries": v })))
    })
    .await?
    .map_err(ApiErr::from)
}

fn name_of(p: &std::path::Path) -> Result<String> {
    Ok(p.file_name().ok_or_else(|| anyhow!("無效的路徑"))?.to_string_lossy().into_owned())
}

async fn put_h(State(st): St, Json(r): Json<XferReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let local = PathBuf::from(&r.local);
    let name = name_of(&local)?;
    let id = st.start_job(format!("上傳 {name} → {}", r.addr), move |job| async move {
        let mut c = Client::connect(&o).await?;
        let streams = c.profile().streams;
        if local.is_dir() {
            let rep = sync_once(&mut c, &local, &join_remote(&r.remote, &name), &SyncOpts { mode: Mode::Push, delete: false, dry_run: false }, &job.prog).await?;
            job.say(&format!("完成：{} 個檔案，實際傳輸 {}", rep.pushed, fmt_bytes(rep.bytes)));
        } else {
            let s = c.put_file(&local, &join_remote(&r.remote, &name), streams, &job.prog).await?;
            job.say(&format!("完成：{}，實際傳輸 {}，{:.2} 秒（{}）", fmt_bytes(s.bytes_total), fmt_bytes(s.bytes_sent), s.secs, fmt_rate(s.bytes_total, s.secs)));
        }
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn get_h(State(st): St, Json(r): Json<XferReq>) -> ApiResult {
    // `remote` = remote path, `local` = destination directory
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let name = r.remote.trim_end_matches('/').rsplit('/').next().unwrap_or("download").to_string();
    let id = st.start_job(format!("下載 {name} ← {}", r.addr), move |job| async move {
        let mut c = Client::connect(&o).await?;
        let streams = c.profile().streams;
        let dest = PathBuf::from(&r.local).join(&name);
        let ent = c.stat(&r.remote).await?.ok_or_else(|| anyhow!("對方找不到：{}", r.remote))?;
        if ent.is_dir {
            let rep = sync_once(&mut c, &dest, &r.remote, &SyncOpts { mode: Mode::Pull, delete: false, dry_run: false }, &job.prog).await?;
            job.say(&format!("完成：{} 個檔案，實際傳輸 {}", rep.pulled, fmt_bytes(rep.bytes)));
        } else {
            let s = c.get_file(&r.remote, &dest, streams, true, &job.prog).await?;
            job.say(&format!("完成：{}，實際傳輸 {}，{:.2} 秒（{}）", fmt_bytes(s.bytes_total), fmt_bytes(s.bytes_sent), s.secs, fmt_rate(s.bytes_total, s.secs)));
        }
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn sync_h(State(st): St, Json(r): Json<SyncReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let mode = match r.mode.as_str() {
        "push" => Mode::Push,
        "pull" => Mode::Pull,
        "two-way" => Mode::TwoWay,
        m => return Err(anyhow!("未知的同步模式 {m}").into()),
    };
    let so = SyncOpts { mode, delete: r.delete && mode != Mode::TwoWay, dry_run: r.dry_run };
    let title = format!("{}{} {} ⇄ {}:{}", if r.dry_run { "預覽 " } else { "同步 " }, r.mode, r.local, r.addr, r.remote);
    let id = st.start_job(title, move |job| async move {
        let mut c = Client::connect(&o).await?;
        let local = PathBuf::from(&r.local);
        let mut first = true;
        loop {
            let rep = sync_once(&mut c, &local, &r.remote, &so, &job.prog).await?;
            if so.dry_run {
                rep.plan.iter().for_each(|l| job.say(l));
                job.say(&format!("預計 {} 個動作（尚未變更任何檔案）", rep.plan.len()));
            } else if first || rep.pushed + rep.pulled + rep.deleted > 0 {
                job.say(&format!("上傳 {}、下載 {}、刪除 {}（實際傳輸 {}）", rep.pushed, rep.pulled, rep.deleted, fmt_bytes(rep.bytes)));
            }
            first = false;
            if r.watch == 0 || so.dry_run {
                break;
            }
            tokio::time::sleep(Duration::from_secs(r.watch.max(1))).await;
        }
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn exec_h(State(st): St, Json(r): Json<ExecReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    if r.command.trim().is_empty() {
        return Err(anyhow!("請輸入指令").into());
    }
    let title = format!("{}：{}", r.addr, r.command.chars().take(60).collect::<String>());
    let id = st.start_job(title, move |job| async move {
        let c = connect(&o).await?;
        let (prog, args): (String, Vec<String>) = if r.shell {
            (r.command.clone(), vec![])
        } else {
            let mut it = r.command.split_whitespace().map(String::from);
            (it.next().unwrap_or_default(), it.collect())
        };
        let j = job.clone();
        let code = c.exec_with(&prog, &args, r.cwd.as_deref().filter(|s| !s.is_empty()), r.shell, false, move |_, d| j.raw(d)).await?;
        job.say(&format!("\n（結束代碼 {code}）"));
        if code != 0 {
            return Err(anyhow!("指令以代碼 {code} 結束"));
        }
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn bench_h(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let bytes = parse_size(r.size.as_deref().unwrap_or("256M"))?;
    let id = st.start_job(format!("連線速度測試 {}", r.addr), move |job| async move {
        let mut c = connect(&o).await?;
        job.say(&format!("連線類型：{}，平行連線 {} 條，加密 {}", c.kind(), c.profile().streams, if c.conn.encrypted { "開" } else { "關" }));
        let (up, down, rtt) = c.bench(bytes).await?;
        job.say(&format!("延遲 {:.0} µs\n上傳 {}\n下載 {}", rtt.as_secs_f64() * 1e6, fmt_rate(bytes, up), fmt_rate(bytes, down)));
        *job.result.lock().unwrap() = Some(json!({ "kind": "bench", "rtt_us": rtt.as_secs_f64() * 1e6, "up_mbps": bytes as f64 * 8.0 / up / 1e6, "down_mbps": bytes as f64 * 8.0 / down / 1e6 }));
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn rambench_h(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let o = st.opts(&r.addr, r.link.as_deref())?;
    let bytes = parse_size(r.size.as_deref().unwrap_or("256M"))?;
    let id = st.start_job(format!("遠端記憶體速度 {}", r.addr), move |job| async move {
        let mut c = connect(&o).await?;
        let (w, rd) = c.mem_bench(bytes).await?;
        job.say(&format!("寫入 {}\n讀取 {}\n（本機 DRAM 通常為 20–100+ GB/s，遠端記憶體只適合當容量層）", fmt_rate(bytes, w), fmt_rate(bytes, rd)));
        *job.result.lock().unwrap() = Some(json!({ "kind": "bench", "up_mbps": bytes as f64 * 8.0 / w / 1e6, "down_mbps": bytes as f64 * 8.0 / rd / 1e6 }));
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn mem_h(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let mut c = connect(&st.opts(&r.addr, r.link.as_deref())?).await?;
    let info = c.info().await?;
    let blocks = c.mem_list().await?;
    Ok(Json(json!({ "capacity": info.pool_capacity, "used": info.pool_used, "blocks": blocks.into_iter().map(|b| json!({ "id": b.id, "size": b.size, "persist": b.persist })).collect::<Vec<_>>() })))
}

async fn mem_free_h(State(st): St, Json(r): Json<AddrReq>) -> ApiResult {
    let mut c = connect(&st.opts(&r.addr, r.link.as_deref())?).await?;
    c.mem_free(r.id).await?;
    Ok(Json(json!({ "ok": true })))
}

fn filter_of(r: &PoolReq) -> Filter {
    Filter { need_gpu: r.need_gpu, min_ram: (r.min_ram_gb * 1073741824.0) as u64, os: r.os.clone(), arch: r.arch.clone(), host: r.host.clone() }
}

async fn gather(st: &Gui, peers: &[PoolPeer]) -> Vec<(String, Option<NodeInfo>, Option<String>)> {
    let mut set = tokio::task::JoinSet::new();
    for (k, p) in peers.iter().enumerate() {
        let o = st.opts(&p.addr, p.link.as_deref());
        let addr = p.addr.clone();
        set.spawn(async move {
            let r: Result<NodeInfo> = async {
                let mut c = connect(&o.map_err(|e| anyhow!(e.1))?).await?;
                c.info().await
            }
            .await;
            (k, addr, r)
        });
    }
    let mut out: Vec<(usize, String, Option<NodeInfo>, Option<String>)> = vec![];
    while let Some(Ok((k, addr, r))) = set.join_next().await {
        match r {
            Ok(i) => out.push((k, addr, Some(i), None)),
            Err(e) => out.push((k, addr, None, Some(format!("{e:#}")))),
        }
    }
    out.sort_by_key(|x| x.0);
    out.into_iter().map(|(_, a, i, e)| (a, i, e)).collect()
}

async fn pool_preview(State(st): St, Json(r): Json<PoolReq>) -> ApiResult {
    let f = filter_of(&r);
    let nodes = gather(&st, &r.peers).await;
    let infos: Vec<NodeInfo> = nodes.iter().filter_map(|n| n.1.clone()).collect();
    let chosen_host = pool::pick(&infos, &f).map(|k| infos[k].id.clone());
    Ok(Json(json!(nodes
        .into_iter()
        .map(|(addr, info, err)| {
            let eligible = info.as_ref().map_or(false, |i| pool::eligible(i, &f));
            let chosen = info.as_ref().map_or(false, |i| Some(&i.id) == chosen_host.as_ref());
            json!({ "addr": addr, "info": info, "error": err, "eligible": eligible, "chosen": chosen })
        })
        .collect::<Vec<_>>())))
}

async fn pool_run(State(st): St, Json(r): Json<PoolReq>) -> ApiResult {
    if r.command.trim().is_empty() {
        return Err(anyhow!("請輸入指令").into());
    }
    let f = filter_of(&r);
    let mut optlist = vec![];
    for p in &r.peers {
        optlist.push(st.opts(&p.addr, p.link.as_deref())?);
    }
    let st2 = st.clone();
    let id = st.start_job(format!("算力池：{}", r.command.chars().take(60).collect::<String>()), move |job| async move {
        let nodes = gather(&st2, &r.peers).await;
        let ok: Vec<(usize, NodeInfo)> = nodes.iter().enumerate().filter_map(|(k, n)| n.1.clone().map(|i| (k, i))).collect();
        let infos: Vec<NodeInfo> = ok.iter().map(|x| x.1.clone()).collect();
        let k = pool::pick(&infos, &f).ok_or_else(|| anyhow!("沒有符合條件的機器（需開啟 --allow-exec，並符合 GPU／RAM／系統／架構條件）"))?;
        let (idx, info) = (&ok[k].0, &infos[k]);
        job.say(&format!("選擇 {}（{} {}，可用 RAM {}）\n", info.hostname, info.os, info.arch, fmt_bytes(info.ram_available)));
        let c = connect(&optlist[*idx]).await?;
        let j = job.clone();
        let code = c.exec_with(&r.command, &[], None, true, false, move |_, d| j.raw(d)).await?;
        job.say(&format!("\n（結束代碼 {code}）"));
        if code != 0 {
            return Err(anyhow!("指令以代碼 {code} 結束"));
        }
        Ok(())
    });
    Ok(Json(json!({ "id": id })))
}

async fn jobs_h(State(st): St) -> ApiResult {
    Ok(Json(json!(st.jobs.lock().unwrap().iter().rev().map(|j| j.summary()).collect::<Vec<_>>())))
}

async fn job_h(State(st): St, AxPath(id): AxPath<u64>) -> ApiResult {
    let j = st.job(id).ok_or_else(|| anyhow!("no such job"))?;
    let log = String::from_utf8_lossy(&j.log.lock().unwrap()).into_owned();
    let mut v = j.summary();
    v["log"] = json!(log);
    v["result"] = j.result.lock().unwrap().clone().unwrap_or(Value::Null);
    Ok(Json(v))
}

async fn job_cancel(State(st): St, AxPath(id): AxPath<u64>) -> ApiResult {
    let j = st.job(id).ok_or_else(|| anyhow!("no such job"))?;
    if !j.done.load(Ordering::Relaxed) {
        if let Some(h) = j.abort.lock().unwrap().take() {
            h.abort();
        }
        j.say("（已取消）");
        j.done.store(true, Ordering::Relaxed);
    }
    Ok(Json(json!({ "ok": true })))
}

async fn job_clear(State(st): St) -> ApiResult {
    st.jobs.lock().unwrap().retain(|j| !j.done.load(Ordering::Relaxed));
    Ok(Json(json!({ "ok": true })))
}

// ------------------------------------------------------------------ entry

pub fn open_browser(url: &str) {
    let r = if cfg!(target_os = "windows") {
        std::process::Command::new("cmd").args(["/C", "start", "", url]).spawn()
    } else if cfg!(target_os = "macos") {
        std::process::Command::new("open").arg(url).spawn()
    } else {
        std::process::Command::new("xdg-open").arg(url).spawn()
    };
    if r.is_err() {
        eprintln!("無法自動開啟瀏覽器，請手動開啟上面的網址。");
    }
}

/// Start the local GUI server in the background and return its URL.
pub async fn start(key: Option<Vec<u8>>, encrypt: bool, port: u16) -> Result<(String, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let port = listener.local_addr()?.port();
    let token = hex::encode(rand::random::<[u8; 16]>());
    let dir = home().join(".tbridge");
    let key = key.or_else(|| std::fs::read_to_string(dir.join("key")).ok().map(|k| k.trim().to_string()).filter(|k| k.len() >= 8).map(String::into_bytes));
    let settings: Settings = std::fs::read_to_string(dir.join("app.json")).ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or_default();
    let autostart = settings.autostart;
    let st = Arc::new(Gui {
        server: Mutex::new(None),
        settings: Mutex::new(settings),
        store: dir.join("gui.json"),
        dir,
        key: Mutex::new(key),
        token: token.clone(),
        port,
        encrypt,
        jobs: Mutex::new(vec![]),
        next: AtomicU64::new(1),
    });
    if autostart {
        if let Err(e) = st.start_server().await {
            eprintln!("自動啟動服務失敗：{e:#}");
        }
    }
    let api = Router::new()
        .route("/status", get(status))
        .route("/key", post(set_key))
        .route("/key/forget", post(key_forget))
        .route("/server", get(server_get))
        .route("/server/start", post(server_start))
        .route("/server/stop", post(server_stop))
        .route("/server/save", post(server_save))
        .route("/peers", get(get_peers).post(put_peers))
        .route("/net", get(net_status))
        .route("/discover", get(discover_h))
        .route("/info", post(info_h))
        .route("/diagnose", post(diagnose_h))
        .route("/rls", post(remote_ls))
        .route("/rmkdir", post(remote_mkdir))
        .route("/rrm", post(remote_rm))
        .route("/lls", get(local_ls))
        .route("/put", post(put_h))
        .route("/get", post(get_h))
        .route("/sync", post(sync_h))
        .route("/exec", post(exec_h))
        .route("/bench", post(bench_h))
        .route("/rambench", post(rambench_h))
        .route("/mem", post(mem_h))
        .route("/memfree", post(mem_free_h))
        .route("/pool/preview", post(pool_preview))
        .route("/pool/run", post(pool_run))
        .route("/jobs", get(jobs_h))
        .route("/jobs/clear", post(job_clear))
        .route("/job/{id}", get(job_h))
        .route("/job/{id}/cancel", post(job_cancel));
    let app = Router::new().route("/", get(index)).nest("/api", api).layer(middleware::from_fn_with_state(st.clone(), guard)).with_state(st);
    let url = format!("http://127.0.0.1:{port}/?t={token}");
    let h = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((url, h))
}

/// Command-line entry: start, optionally open the system browser, run until Ctrl-C.
pub async fn run(key: Option<Vec<u8>>, encrypt: bool, port: u16, open: bool) -> Result<()> {
    let (url, h) = start(key, encrypt, port).await?;
    eprintln!("tbridge 圖形介面：{url}");
    if open {
        open_browser(&url);
    }
    tokio::select! {
        _ = h => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}
