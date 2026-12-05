//! Secure framed transport.
//!
//! Handshake: SPAKE2 (password-authenticated key exchange) over the shared pairing key, then
//! mutual key-confirmation bound to the transcript. A wrong key never yields a usable session
//! and the transcript cannot be brute-forced offline.
//! Frames: u32 length | ChaCha20-Poly1305( flag | payload ), flag bit0 = LZ4.
//! Encryption is on unless BOTH sides opt out (`--insecure-no-encrypt`), which only makes
//! sense on a trusted point-to-point cable where CPU is the bottleneck.
use crate::link::{LinkKind, Profile};
use crate::proto::Msg;
use anyhow::{anyhow, bail, Context, Result};
use chacha20poly1305::{aead::{Aead, KeyInit}, ChaCha20Poly1305, Key, Nonce};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

pub const MAX_FRAME: usize = 64 << 20;

pub struct Tx {
    w: BufWriter<OwnedWriteHalf>,
    aead: Option<ChaCha20Poly1305>,
    ctr: u64,
    compress: bool,
    skip_compress: u32,
}

pub struct Rx {
    r: BufReader<OwnedReadHalf>,
    aead: Option<ChaCha20Poly1305>,
    ctr: u64,
}

pub struct Conn {
    pub rx: Rx,
    pub tx: Tx,
    pub peer: SocketAddr,
    pub kind: LinkKind,
    pub profile: Profile,
    pub encrypted: bool,
}

fn nonce(ctr: u64) -> Nonce {
    let mut n = [0u8; 12];
    n[4..].copy_from_slice(&ctr.to_le_bytes());
    *Nonce::from_slice(&n)
}

impl Tx {
    pub async fn send(&mut self, m: &Msg) -> Result<()> {
        let raw = postcard::to_stdvec(m).context("encode")?;
        let mut flag = 0u8;
        let mut payload = raw;
        if self.compress && payload.len() >= 512 {
            if self.skip_compress > 0 {
                self.skip_compress -= 1;
            } else {
                let c = lz4_flex::block::compress_prepend_size(&payload);
                if c.len() * 10 < payload.len() * 9 {
                    flag = 1;
                    payload = c;
                } else {
                    self.skip_compress = 32; // incompressible data: stop wasting CPU for a while
                }
            }
        }
        let mut body = Vec::with_capacity(payload.len() + 1);
        body.push(flag);
        body.extend_from_slice(&payload);
        let body = match &self.aead {
            Some(a) => {
                let c = a.encrypt(&nonce(self.ctr), body.as_slice()).map_err(|_| anyhow!("encrypt failed"))?;
                self.ctr += 1;
                c
            }
            None => body,
        };
        if body.len() > MAX_FRAME {
            bail!("frame too large");
        }
        self.w.write_all(&(body.len() as u32).to_be_bytes()).await?;
        self.w.write_all(&body).await?;
        self.w.flush().await?;
        Ok(())
    }
}

impl Rx {
    /// `None` on clean EOF at a frame boundary.
    pub async fn recv_opt(&mut self) -> Result<Option<Msg>> {
        let mut len = [0u8; 4];
        match self.r.read_exact(&mut len).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let n = u32::from_be_bytes(len) as usize;
        if n == 0 || n > MAX_FRAME + 64 {
            bail!("bad frame length {n}");
        }
        let mut buf = vec![0u8; n];
        self.r.read_exact(&mut buf).await?;
        let body = match &self.aead {
            Some(a) => {
                let p = a.decrypt(&nonce(self.ctr), buf.as_slice()).map_err(|_| anyhow!("decrypt failed (tampered or wrong key)"))?;
                self.ctr += 1;
                p
            }
            None => buf,
        };
        let (flag, data) = body.split_first().ok_or_else(|| anyhow!("empty frame"))?;
        let msg = if flag & 1 == 1 {
            if data.len() < 4 || u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize > MAX_FRAME {
                bail!("bad compressed frame");
            }
            let d = lz4_flex::block::decompress_size_prepended(data).map_err(|e| anyhow!("lz4: {e}"))?;
            postcard::from_bytes(&d)?
        } else {
            postcard::from_bytes(data)?
        };
        Ok(Some(msg))
    }

    pub async fn recv(&mut self) -> Result<Msg> {
        self.recv_opt().await?.ok_or_else(|| anyhow!("connection closed"))
    }

    /// Move reading into a task so it can be used inside `select!` (recv itself is not cancel-safe).
    pub fn pump(mut self) -> mpsc::Receiver<Result<Msg>> {
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            loop {
                match self.recv_opt().await {
                    Ok(Some(m)) => {
                        if tx.send(Ok(m)).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                }
            }
        });
        rx
    }
}

impl Conn {
    pub async fn send(&mut self, m: &Msg) -> Result<()> {
        self.tx.send(m).await
    }
    pub async fn recv(&mut self) -> Result<Msg> {
        self.rx.recv().await
    }
}

async fn read_hello(rd: &mut OwnedReadHalf) -> Result<(Vec<u8>, bool)> {
    let mut hdr = [0u8; 7];
    rd.read_exact(&mut hdr).await.context("peer closed during handshake")?;
    if &hdr[..4] != b"TBR1" {
        bail!("peer is not speaking tbridge");
    }
    let n = u16::from_be_bytes([hdr[5], hdr[6]]) as usize;
    if n == 0 || n > 256 {
        bail!("bad handshake");
    }
    let mut m = vec![0u8; n];
    rd.read_exact(&mut m).await?;
    let mut full = hdr.to_vec();
    full.extend_from_slice(&m);
    Ok((full, hdr[4] != 0))
}

pub async fn handshake(
    stream: TcpStream,
    key: &[u8],
    initiator: bool,
    want_encrypt: bool,
    kind: LinkKind,
    profile: Profile,
) -> Result<Conn> {
    let peer = stream.peer_addr()?;
    let (mut rd, mut wr) = stream.into_split();

    let (spake, out_msg) = Spake2::<Ed25519Group>::start_symmetric(&Password::new(key), &Identity::new(b"tbridge-v1"));
    let mut hello = Vec::with_capacity(7 + out_msg.len());
    hello.extend_from_slice(b"TBR1");
    hello.push(want_encrypt as u8);
    hello.extend_from_slice(&(out_msg.len() as u16).to_be_bytes());
    hello.extend_from_slice(&out_msg);
    wr.write_all(&hello).await?;
    wr.flush().await?;

    let (peer_hello, peer_enc) = read_hello(&mut rd).await?;
    let shared = spake.finish(&peer_hello[7..]).map_err(|e| anyhow!("key exchange failed: {e:?}"))?;
    let encrypt = want_encrypt || peer_enc;

    let (ih, rh) = if initiator { (&hello, &peer_hello) } else { (&peer_hello, &hello) };
    let mut th = blake3::Hasher::new();
    th.update(ih);
    th.update(rh);
    let transcript = th.finalize();
    let ck = blake3::derive_key("tbridge confirm", &shared);
    let mac = |role: u8| {
        let mut h = blake3::Hasher::new_keyed(&ck);
        h.update(&[role]);
        h.update(transcript.as_bytes());
        h.finalize()
    };
    let bad_key = || anyhow!("authentication failed: wrong pairing key?");
    if initiator {
        wr.write_all(mac(b'I').as_bytes()).await?;
        wr.flush().await?;
        let mut got = [0u8; 32];
        rd.read_exact(&mut got).await.map_err(|_| bad_key())?;
        if blake3::Hash::from(got) != mac(b'R') {
            return Err(bad_key());
        }
    } else {
        let mut got = [0u8; 32];
        rd.read_exact(&mut got).await.map_err(|_| bad_key())?;
        if blake3::Hash::from(got) != mac(b'I') {
            return Err(bad_key());
        }
        wr.write_all(mac(b'R').as_bytes()).await?;
        wr.flush().await?;
    }

    let k_i2r = blake3::derive_key("tbridge i2r", &shared);
    let k_r2i = blake3::derive_key("tbridge r2i", &shared);
    let (ktx, krx) = if initiator { (k_i2r, k_r2i) } else { (k_r2i, k_i2r) };
    let mk = |k: [u8; 32]| encrypt.then(|| ChaCha20Poly1305::new(Key::from_slice(&k)));
    Ok(Conn {
        rx: Rx { r: BufReader::with_capacity(256 * 1024, rd), aead: mk(krx), ctr: 0 },
        tx: Tx { w: BufWriter::with_capacity(64 * 1024, wr), aead: mk(ktx), ctr: 0, compress: profile.compress, skip_compress: 0 },
        peer,
        kind,
        profile,
        encrypted: encrypt,
    })
}
