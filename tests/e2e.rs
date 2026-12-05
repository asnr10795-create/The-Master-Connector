use std::path::{Path, PathBuf};
use std::sync::Arc;
use tbridge::client::{Client, ConnectOpts, Progress};
use tbridge::link::LinkKind;
use tbridge::proto::Services;
use tbridge::server::{serve, ServerConfig};
use tbridge::sync::{sync_once, Mode, SyncOpts};
use tokio::net::TcpListener;

const KEY: &[u8] = b"correct horse battery";

struct Env {
    addr: String,
    root: PathBuf,
    work: PathBuf,
}

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("tbridge-test-{tag}-{}", rand::random::<u32>()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn start(link: LinkKind, encrypt: bool) -> Env {
    let base = tmpdir("env");
    let (root, work) = (base.join("share"), base.join("work"));
    std::fs::create_dir_all(&work).unwrap();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let cfg = ServerConfig {
        root: root.clone(),
        key: KEY.to_vec(),
        encrypt,
        services: Services { files: true, exec: true, clipboard: false, input: false, forward: true },
        pool_capacity: 64 << 20,
        forward_allow: vec![],
        link,
        id: "test".into(),
    };
    tokio::spawn(async move { serve(l, cfg).await.unwrap() });
    Env { addr, root, work }
}

fn opts(env: &Env, link: LinkKind, encrypt: bool) -> ConnectOpts {
    ConnectOpts { addr: env.addr.clone(), key: KEY.to_vec(), encrypt, link }
}

fn pseudo(n: usize, seed: u8) -> Vec<u8> {
    let mut x = 0x9E3779B97F4A7C15u64 ^ seed as u64;
    (0..n).map(|_| { x ^= x << 13; x ^= x >> 7; x ^= x << 17; (x >> 24) as u8 }).collect()
}

async fn roundtrip(link: LinkKind, encrypt: bool) {
    let env = start(link, encrypt).await;
    let mut c = Client::connect(&opts(&env, link, encrypt)).await.unwrap();
    assert_eq!(c.kind(), link);
    let prog = Arc::new(Progress::default());

    // 13 MiB + odd tail: exercises multi-stream, ragged last block
    let data = pseudo(13 * 1024 * 1024 + 4321, 1);
    let src = env.work.join("big.bin");
    std::fs::write(&src, &data).unwrap();
    let st = c.put_file(&src, "dir/big.bin", c.profile().streams, &prog).await.unwrap();
    assert_eq!(st.bytes_sent, data.len() as u64);
    assert_eq!(std::fs::read(env.root.join("dir/big.bin")).unwrap(), data);

    // unchanged re-upload sends nothing; a 1-byte edit sends about one block
    let st = c.put_file(&src, "dir/big.bin", c.profile().streams, &prog).await.unwrap();
    assert_eq!(st.bytes_sent, 0);
    let mut edited = data.clone();
    edited[5_000_000] ^= 0xFF;
    std::fs::write(&src, &edited).unwrap();
    let st = c.put_file(&src, "dir/big.bin", c.profile().streams, &prog).await.unwrap();
    assert!(st.bytes_sent > 0 && st.bytes_sent <= c.profile().hash_block as u64 + 1, "sent {}", st.bytes_sent);
    assert_eq!(std::fs::read(env.root.join("dir/big.bin")).unwrap(), edited);

    // download + verify
    let dst = env.work.join("back.bin");
    c.get_file("dir/big.bin", &dst, c.profile().streams, true, &prog).await.unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), edited);

    // empty file
    std::fs::write(env.work.join("empty"), b"").unwrap();
    c.put_file(&env.work.join("empty"), "empty", 2, &prog).await.unwrap();
    assert_eq!(std::fs::metadata(env.root.join("empty")).unwrap().len(), 0);

    // ping + info
    c.ping().await.unwrap();
    let info = c.info().await.unwrap();
    assert!(info.cpu_cores > 0 && info.ram_total > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tb5_profile() { roundtrip(LinkKind::Tb5, true).await }
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tb4_profile_no_encrypt() { roundtrip(LinkKind::Tb4, false).await }
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usb2_profile_compressed() { roundtrip(LinkKind::Usb2, true).await }

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_key_rejected() {
    let env = start(LinkKind::Lan, true).await;
    let mut o = opts(&env, LinkKind::Lan, true);
    o.key = b"definitely wrong key".to_vec();
    let r = Client::connect(&o).await;
    assert!(r.is_err(), "wrong key must not connect");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn path_traversal_blocked() {
    let env = start(LinkKind::Lan, true).await;
    let mut c = Client::connect(&opts(&env, LinkKind::Lan, true)).await.unwrap();
    let prog = Arc::new(Progress::default());
    std::fs::write(env.work.join("x"), b"x").unwrap();
    for bad in ["../evil", "a/../../evil", "..\\evil"] {
        assert!(c.put_file(&env.work.join("x"), bad, 1, &prog).await.is_err(), "{bad}");
    }
    assert!(c.list("..", false).await.is_err());
    assert!(c.remove("", true).await.is_err());
    assert!(!env.root.parent().unwrap().join("evil").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_push_pull_two_way() {
    let env = start(LinkKind::Tb4, true).await;
    let mut c = Client::connect(&opts(&env, LinkKind::Tb4, true)).await.unwrap();
    let prog = Arc::new(Progress::default());
    let local = env.work.join("proj");
    std::fs::create_dir_all(local.join("sub")).unwrap();
    for i in 0..30 {
        std::fs::write(local.join(format!("sub/f{i}.txt")), pseudo(1000 + i * 37, i as u8)).unwrap();
    }
    std::fs::write(local.join("big.bin"), pseudo(9 << 20, 7)).unwrap();

    let push = SyncOpts { mode: Mode::Push, delete: true, dry_run: false };
    let r = sync_once(&mut c, &local, "proj", &push, &prog).await.unwrap();
    assert_eq!(r.pushed, 31);
    assert_eq!(std::fs::read(env.root.join("proj/big.bin")).unwrap(), std::fs::read(local.join("big.bin")).unwrap());
    // idempotent
    let r = sync_once(&mut c, &local, "proj", &push, &prog).await.unwrap();
    assert_eq!(r.pushed + r.pulled + r.deleted, 0);
    // mirror deletes
    std::fs::remove_file(local.join("sub/f0.txt")).unwrap();
    let r = sync_once(&mut c, &local, "proj", &push, &prog).await.unwrap();
    assert_eq!(r.deleted, 1);
    assert!(!env.root.join("proj/sub/f0.txt").exists());

    // pull into a fresh dir
    let copy = env.work.join("copy");
    let pull = SyncOpts { mode: Mode::Pull, delete: false, dry_run: false };
    let r = sync_once(&mut c, &copy, "proj", &pull, &prog).await.unwrap();
    assert_eq!(r.pulled, 30);
    assert_eq!(std::fs::read(copy.join("sub/f5.txt")).unwrap(), std::fs::read(local.join("sub/f5.txt")).unwrap());

    // two-way: newer side wins, new files flow both ways
    std::fs::write(env.root.join("proj/only_remote.txt"), b"r").unwrap();
    std::fs::write(local.join("only_local.txt"), b"l").unwrap();
    let tw = SyncOpts { mode: Mode::TwoWay, delete: false, dry_run: false };
    sync_once(&mut c, &local, "proj", &tw, &prog).await.unwrap();
    assert!(local.join("only_remote.txt").exists());
    assert!(env.root.join("proj/only_local.txt").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exec_and_forward_and_ram() {
    let env = start(LinkKind::Tb5, true).await;
    let o = opts(&env, LinkKind::Tb5, true);

    // --- exec (exit code propagation)
    let c = Client::connect(&o).await.unwrap();
    let code = c.exec("sh", &["-c".into(), "echo hi; exit 7".into()], None, false, false).await.unwrap();
    assert_eq!(code, 7);

    // --- TCP tunnel: echo server on loopback, reached through the encrypted link
    let echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let echo_port = echo.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = echo.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut r, mut w) = s.split();
                let _ = tokio::io::copy(&mut r, &mut w).await;
            });
        }
    });
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lport = probe.local_addr().unwrap().port();
    drop(probe);
    let o2 = o.clone();
    tokio::spawn(async move { let _ = Client::forward(o2, format!("127.0.0.1:{lport}"), "127.0.0.1".into(), echo_port).await; });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", lport)).await.unwrap();
    let payload = pseudo(96 << 20, 9);
    let p2 = payload.clone();
    let (mut r, mut w) = s.split();
    let wr = async { w.write_all(&p2).await.unwrap(); w.shutdown().await.unwrap(); };
    let rd = async { let mut got = vec![]; r.read_to_end(&mut got).await.unwrap(); got };
    let (_, got) = tokio::time::timeout(std::time::Duration::from_secs(40), async { tokio::join!(wr, rd) }).await.expect("tunnel deadlocked");
    assert_eq!(got, payload);

    // forwarding to a non-allowed target is refused
    let mut c = Client::connect(&o).await.unwrap();
    assert!(c.expect_ok(tbridge::proto::Msg::Forward { host: "8.8.8.8".into(), port: 53 }).await.is_err());

    // --- remote RAM pool
    let mut c = Client::connect(&o).await.unwrap();
    let id = c.mem_alloc(1 << 20, false).await.unwrap();
    c.mem_write(id, 100, vec![1, 2, 3, 4]).await.unwrap();
    assert_eq!(c.mem_read(id, 100, 4).await.unwrap(), vec![1, 2, 3, 4]);
    assert!(c.mem_alloc(1 << 30, false).await.is_err(), "pool cap enforced");
    assert!(c.mem_write(id, (1 << 20) - 2, vec![0; 4]).await.is_err(), "bounds enforced");
    let (w, r) = c.mem_bench(32 << 20).await.unwrap();
    assert!(w > 0.0 && r > 0.0);
    c.mem_free(id).await.unwrap();

    // --- raw bench
    let (up, down, _) = c.bench(32 << 20).await.unwrap();
    assert!(up > 0.0 && down > 0.0);
}

#[allow(dead_code)]
fn _unused(_: &Path) {}
