//! Two-way clipboard sync (text). Feature `clipboard`.
use crate::net::Tx;
use crate::proto::Msg;
use anyhow::Result;
use std::time::Duration;
use tokio::sync::mpsc;

const MAX_TEXT: usize = 8 << 20;

fn clip_thread(out: mpsc::UnboundedSender<String>, inc: std::sync::mpsc::Receiver<String>) {
    let Ok(mut cb) = arboard::Clipboard::new() else { return };
    let mut last = cb.get_text().unwrap_or_default(); // don't push whatever was there before we started
    loop {
        loop {
            match inc.try_recv() {
                Ok(t) => {
                    if cb.set_text(t.clone()).is_ok() {
                        last = t; // remember it so we don't echo it back
                    }
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => break,
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return,
            }
        }
        if let Ok(t) = cb.get_text() {
            if t != last && t.len() <= MAX_TEXT {
                last = t.clone();
                if out.send(t).is_err() {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Symmetric: both client and server run this after `ClipSync` was acknowledged.
pub async fn run(mut pump: mpsc::Receiver<Result<Msg>>, mut tx: Tx) -> Result<()> {
    let (out_tx, mut out_rx) = mpsc::unbounded_channel();
    let (in_tx, in_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || clip_thread(out_tx, in_rx));
    loop {
        tokio::select! {
            t = out_rx.recv() => match t {
                Some(t) => tx.send(&Msg::ClipSet(t)).await?,
                None => return Ok(()),
            },
            m = pump.recv() => match m {
                Some(Ok(Msg::ClipSet(t))) if t.len() <= MAX_TEXT => { let _ = in_tx.send(t); }
                Some(Ok(_)) => {}
                _ => return Ok(()),
            },
        }
    }
}
