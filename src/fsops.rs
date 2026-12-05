//! Filesystem helpers: root-jailed paths, positional I/O, block hashing, dirty-range planning.
use anyhow::{bail, Result};
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

pub const PART_EXT: &str = ".tbpart";

/// Join a client-supplied relative path onto `root`, refusing anything that could escape it.
pub fn safe_join(root: &Path, rel: &str) -> Result<PathBuf> {
    let mut out = root.to_path_buf();
    for comp in rel.split(['/', '\\']) {
        match comp {
            "" | "." => {}
            ".." => bail!("path escapes root"),
            c if c.contains(['\0', ':']) => bail!("illegal character in path"),
            c => out.push(c),
        }
    }
    // Refuse symlink escapes: the deepest existing ancestor must still live inside root.
    let rc = root.canonicalize()?;
    let mut probe = out.clone();
    loop {
        if let Ok(c) = probe.canonicalize() {
            if !c.starts_with(&rc) {
                bail!("path escapes root");
            }
            break;
        }
        if !probe.pop() {
            break;
        }
    }
    Ok(out)
}

pub fn part_path(p: &Path) -> PathBuf {
    let mut s = p.as_os_str().to_owned();
    s.push(PART_EXT);
    PathBuf::from(s)
}

#[cfg(unix)]
pub fn write_all_at(f: &File, buf: &[u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(f, buf, off)
}
#[cfg(windows)]
pub fn write_all_at(f: &File, mut buf: &[u8], mut off: u64) -> io::Result<()> {
    while !buf.is_empty() {
        let n = std::os::windows::fs::FileExt::seek_write(f, buf, off)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        buf = &buf[n..];
        off += n as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn read_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(f, buf, off)
}
#[cfg(windows)]
fn read_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(f, buf, off)
}

/// Read up to `len` bytes at `off` (short only at EOF).
pub fn read_at_vec(f: &File, off: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut v = vec![0u8; len];
    let mut got = 0;
    while got < len {
        let n = read_at(f, &mut v[got..], off + got as u64)?;
        if n == 0 {
            break;
        }
        got += n;
    }
    v.truncate(got);
    Ok(v)
}

fn read_full(r: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut got = 0;
    while got < buf.len() {
        let n = r.read(&mut buf[got..])?;
        if n == 0 {
            break;
        }
        got += n;
    }
    Ok(got)
}

/// Per-block blake3 plus whole-file blake3, in one pass.
pub fn hash_blocks(path: &Path, block: usize) -> io::Result<(Vec<[u8; 32]>, [u8; 32])> {
    let mut f = File::open(path)?;
    let mut buf = vec![0u8; block];
    let mut full = blake3::Hasher::new();
    let mut v = Vec::new();
    loop {
        let n = read_full(&mut f, &mut buf)?;
        if n == 0 {
            break;
        }
        full.update(&buf[..n]);
        v.push(*blake3::hash(&buf[..n]).as_bytes());
        if n < block {
            break;
        }
    }
    Ok((v, *full.finalize().as_bytes()))
}

pub fn hash_file(path: &Path) -> io::Result<[u8; 32]> {
    let mut f = File::open(path)?;
    let mut buf = vec![0u8; 1 << 20];
    let mut h = blake3::Hasher::new();
    loop {
        let n = read_full(&mut f, &mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(*h.finalize().as_bytes())
}

/// Byte ranges (start, end) of `size`-byte source whose blocks differ from the target's hashes.
pub fn dirty_ranges(local: &[[u8; 32]], remote: &[[u8; 32]], block: u64, size: u64) -> Vec<(u64, u64)> {
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (i, h) in local.iter().enumerate() {
        if remote.get(i) == Some(h) {
            continue;
        }
        let s = i as u64 * block;
        let e = (s + block).min(size);
        match out.last_mut() {
            Some(last) if last.1 == s => last.1 = e,
            _ => out.push((s, e)),
        }
    }
    out
}

pub fn set_mtime(path: &Path, mtime: i64) -> io::Result<()> {
    let f = std::fs::OpenOptions::new().write(true).open(path)?;
    f.set_modified(UNIX_EPOCH + Duration::from_secs(mtime.max(0) as u64))
}

/// Atomic-ish replace (Windows cannot rename over an existing file).
pub fn replace_file(from: &Path, to: &Path) -> io::Result<()> {
    match std::fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(_) if to.exists() => {
            std::fs::remove_file(to)?;
            std::fs::rename(from, to)
        }
        Err(e) => Err(e),
    }
}
