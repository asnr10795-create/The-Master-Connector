//! Directory copy / mirror / two-way sync on top of put_file/get_file.
use crate::client::{join_remote, local_join, Client, Progress};
use crate::proto::Entry;
use anyhow::Result;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::task::JoinSet;
use walkdir::WalkDir;

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Mode {
    /// local -> remote
    Push,
    /// remote -> local
    Pull,
    /// both directions, newer mtime wins (deletions are not propagated)
    TwoWay,
}

#[derive(Clone, Copy, Debug)]
pub struct SyncOpts {
    pub mode: Mode,
    /// Push/Pull only: remove files on the destination that don't exist on the source.
    pub delete: bool,
    pub dry_run: bool,
}

#[derive(Default, Debug)]
pub struct SyncReport {
    pub pushed: usize,
    pub pulled: usize,
    pub deleted: usize,
    pub bytes: u64,
    pub plan: Vec<String>,
}

#[derive(Clone, Debug)]
enum Action {
    MkdirRemote(String),
    MkdirLocal(String),
    Push(String, u64),
    Pull(String, u64),
    DelRemote(String, bool),
    DelLocal(String, bool),
}

const SMALL: u64 = 8 << 20;

fn local_entries(dir: &Path) -> Result<BTreeMap<String, Entry>> {
    let mut m = BTreeMap::new();
    if !dir.is_dir() {
        return Ok(m);
    }
    for e in WalkDir::new(dir).min_depth(1).follow_links(false) {
        let e = e?;
        let md = e.metadata()?;
        if md.file_type().is_symlink() {
            continue;
        }
        let rel = e.path().strip_prefix(dir)?.to_string_lossy().replace('\\', "/");
        if rel.ends_with(crate::fsops::PART_EXT) {
            continue;
        }
        m.insert(rel.clone(), Entry { path: rel, is_dir: md.is_dir(), size: if md.is_dir() { 0 } else { md.len() }, mtime: crate::util::unix_mtime(&md) });
    }
    Ok(m)
}

fn differs(a: &Entry, b: &Entry) -> bool {
    a.size != b.size || (a.mtime - b.mtime).abs() > 2
}

pub async fn sync_once(client: &mut Client, local: &Path, remote: &str, o: &SyncOpts, prog: &Arc<Progress>) -> Result<SyncReport> {
    client.mkdir(remote).await?;
    if o.mode != Mode::Push && !o.dry_run {
        tokio::fs::create_dir_all(local).await?;
    }
    let ld = local.to_owned();
    let lmap = tokio::task::spawn_blocking(move || local_entries(&ld)).await??;
    let rmap: BTreeMap<String, Entry> = client.list(remote, true).await?.into_iter().map(|e| (e.path.clone(), e)).collect();

    let mut acts: Vec<Action> = vec![];
    let push_ok = o.mode != Mode::Pull;
    let pull_ok = o.mode != Mode::Push;
    for (p, l) in &lmap {
        match rmap.get(p) {
            None if push_ok => acts.push(if l.is_dir { Action::MkdirRemote(p.clone()) } else { Action::Push(p.clone(), l.size) }),
            Some(r) if l.is_dir != r.is_dir => acts.push(Action::Push(String::new(), 0)), // type conflict marker
            Some(r) if !l.is_dir && differs(l, r) => {
                let push = match o.mode {
                    Mode::Push => true,
                    Mode::Pull => false,
                    Mode::TwoWay => l.mtime > r.mtime,
                };
                if push && push_ok {
                    acts.push(Action::Push(p.clone(), l.size));
                } else if !push && pull_ok && (o.mode == Mode::Pull || r.mtime > l.mtime) {
                    acts.push(Action::Pull(p.clone(), r.size));
                }
            }
            _ => {}
        }
    }
    for (p, r) in &rmap {
        if lmap.contains_key(p) {
            continue;
        }
        if pull_ok {
            acts.push(if r.is_dir { Action::MkdirLocal(p.clone()) } else { Action::Pull(p.clone(), r.size) });
        }
    }
    acts.retain(|a| !matches!(a, Action::Push(p, _) if p.is_empty()));
    if o.delete {
        // deepest paths first so directories are empty when removed
        let mut dels: Vec<(String, bool, bool)> = vec![];
        if o.mode == Mode::Push {
            dels.extend(rmap.iter().filter(|(p, _)| !lmap.contains_key(*p)).map(|(p, e)| (p.clone(), e.is_dir, true)));
        } else if o.mode == Mode::Pull {
            dels.extend(lmap.iter().filter(|(p, _)| !rmap.contains_key(*p)).map(|(p, e)| (p.clone(), e.is_dir, false)));
        }
        dels.sort_by(|a, b| b.0.len().cmp(&a.0.len()));
        for (p, dir, remote_side) in dels {
            acts.push(if remote_side { Action::DelRemote(p, dir) } else { Action::DelLocal(p, dir) });
        }
    }

    let mut rep = SyncReport::default();
    for a in &acts {
        rep.plan.push(match a {
            Action::MkdirRemote(p) => format!("mkdir  remote:{p}"),
            Action::MkdirLocal(p) => format!("mkdir  local:{p}"),
            Action::Push(p, s) => format!("push   {p} ({})", crate::util::fmt_bytes(*s)),
            Action::Pull(p, s) => format!("pull   {p} ({})", crate::util::fmt_bytes(*s)),
            Action::DelRemote(p, _) => format!("delete remote:{p}"),
            Action::DelLocal(p, _) => format!("delete local:{p}"),
        });
    }
    if o.dry_run || acts.is_empty() {
        return Ok(rep);
    }

    // 1) directories, 2) small files in parallel, 3) big files one by one with all streams, 4) deletions
    let mut small = vec![];
    let mut big = vec![];
    let mut dels = vec![];
    for a in acts {
        match &a {
            Action::MkdirRemote(p) => client.mkdir(&join_remote(remote, p)).await?,
            Action::MkdirLocal(p) => tokio::fs::create_dir_all(local_join(local, p)).await?,
            Action::Push(_, s) | Action::Pull(_, s) => {
                if *s < SMALL { small.push(a) } else { big.push(a) }
            }
            Action::DelRemote(..) | Action::DelLocal(..) => dels.push(a),
        }
    }
    let rep = Arc::new(Mutex::new(rep));
    if !small.is_empty() {
        let workers = client.profile().streams.clamp(1, 4).min(small.len());
        let q = Arc::new(Mutex::new(small));
        let mut set = JoinSet::new();
        for _ in 0..workers {
            let (opts, q, rep, prog) = (client.opts.clone(), q.clone(), rep.clone(), prog.clone());
            let (local, remote) = (local.to_owned(), remote.to_string());
            set.spawn(async move {
                let mut c = Client::connect(&opts).await?;
                loop {
                    let a = q.lock().unwrap().pop();
                    let Some(a) = a else { break };
                    run_file_action(&mut c, &a, &local, &remote, 1, &prog, &rep).await?;
                }
                Ok::<_, anyhow::Error>(())
            });
        }
        while let Some(r) = set.join_next().await {
            r??;
        }
    }
    let streams = client.profile().streams;
    for a in big {
        run_file_action(client, &a, local, remote, streams, prog, &rep).await?;
    }
    for a in dels {
        match a {
            Action::DelRemote(p, dir) => client.remove(&join_remote(remote, &p), dir).await?,
            Action::DelLocal(p, dir) => {
                let lp = local_join(local, &p);
                if dir { tokio::fs::remove_dir_all(lp).await? } else { tokio::fs::remove_file(lp).await? }
            }
            _ => {}
        }
        rep.lock().unwrap().deleted += 1;
    }
    let mut out = std::mem::take(&mut *rep.lock().unwrap());
    out.plan.shrink_to_fit();
    Ok(out)
}

async fn run_file_action(c: &mut Client, a: &Action, local: &Path, remote: &str, streams: usize, prog: &Arc<Progress>, rep: &Arc<Mutex<SyncReport>>) -> Result<()> {
    match a {
        Action::Push(p, _) => {
            let st = c.put_file(&local_join(local, p), &join_remote(remote, p), streams, prog).await?;
            let mut r = rep.lock().unwrap();
            r.pushed += 1;
            r.bytes += st.bytes_sent;
        }
        Action::Pull(p, _) => {
            let st = c.get_file(&join_remote(remote, p), &local_join(local, p), streams, true, prog).await?;
            let mut r = rep.lock().unwrap();
            r.pulled += 1;
            r.bytes += st.bytes_sent;
        }
        _ => {}
    }
    Ok(())
}
