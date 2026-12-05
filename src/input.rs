//! EXPERIMENTAL keyboard/mouse sharing. Feature `input`.
//!
//! `capture` runs on the machine whose keyboard/mouse you use; `inject` runs on the machine being
//! controlled (served via `serve --allow-input`). Press the toggle key (ScrollLock) on the capturing
//! machine to switch between controlling locally and remotely. While remote, keys / buttons / wheel
//! are swallowed locally; the local cursor still moves (deltas are forwarded).
use crate::net::Tx;
use crate::proto::{InputEvent, Msg};
use anyhow::{anyhow, Result};
use enigo::{Axis, Button as EButton, Coordinate, Direction, Enigo, Key as EKey, Keyboard, Mouse, Settings};
use rdev::{Button, EventType, Key};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

fn map_key(name: &str) -> Option<EKey> {
    if let Some(l) = name.strip_prefix("Key") {
        if l.len() == 1 {
            return Some(EKey::Unicode(l.to_ascii_lowercase().chars().next()?));
        }
    }
    if let Some(d) = name.strip_prefix("Num") {
        if d.len() == 1 && d.as_bytes()[0].is_ascii_digit() {
            return Some(EKey::Unicode(d.chars().next()?));
        }
    }
    Some(match name {
        "Return" => EKey::Return,
        "Escape" => EKey::Escape,
        "Backspace" => EKey::Backspace,
        "Tab" => EKey::Tab,
        "Space" => EKey::Space,
        "Delete" => EKey::Delete,
        "UpArrow" => EKey::UpArrow,
        "DownArrow" => EKey::DownArrow,
        "LeftArrow" => EKey::LeftArrow,
        "RightArrow" => EKey::RightArrow,
        "Home" => EKey::Home,
        "End" => EKey::End,
        "PageUp" => EKey::PageUp,
        "PageDown" => EKey::PageDown,
        "ShiftLeft" | "ShiftRight" => EKey::Shift,
        "ControlLeft" | "ControlRight" => EKey::Control,
        "Alt" | "AltGr" => EKey::Alt,
        "MetaLeft" | "MetaRight" => EKey::Meta,
        "CapsLock" => EKey::CapsLock,
        "F1" => EKey::F1, "F2" => EKey::F2, "F3" => EKey::F3, "F4" => EKey::F4,
        "F5" => EKey::F5, "F6" => EKey::F6, "F7" => EKey::F7, "F8" => EKey::F8,
        "F9" => EKey::F9, "F10" => EKey::F10, "F11" => EKey::F11, "F12" => EKey::F12,
        // US-layout punctuation
        "Minus" => EKey::Unicode('-'), "Equal" => EKey::Unicode('='),
        "LeftBracket" => EKey::Unicode('['), "RightBracket" => EKey::Unicode(']'),
        "SemiColon" => EKey::Unicode(';'), "Quote" => EKey::Unicode('\''),
        "BackSlash" => EKey::Unicode('\\'), "Comma" => EKey::Unicode(','),
        "Dot" => EKey::Unicode('.'), "Slash" => EKey::Unicode('/'),
        "BackQuote" => EKey::Unicode('`'),
        _ => return None,
    })
}

/// Controlled side.
pub async fn inject(mut pump: mpsc::Receiver<Result<Msg>>) -> Result<()> {
    let (tx, rx) = std::sync::mpsc::channel::<InputEvent>();
    let worker = std::thread::spawn(move || -> Result<()> {
        let mut e = Enigo::new(&Settings::default()).map_err(|e| anyhow!("input backend: {e}"))?;
        while let Ok(ev) = rx.recv() {
            let dir = |d: bool| if d { Direction::Press } else { Direction::Release };
            let _ = match ev {
                InputEvent::Move { dx, dy } => e.move_mouse(dx, dy, Coordinate::Rel),
                InputEvent::Button { button, down } => {
                    let b = match button { 0 => EButton::Left, 1 => EButton::Right, _ => EButton::Middle };
                    e.button(b, dir(down))
                }
                InputEvent::Wheel { dx, dy } => {
                    let _ = if dx != 0 { e.scroll(-dx as i32, Axis::Horizontal) } else { Ok(()) };
                    if dy != 0 { e.scroll(-dy as i32, Axis::Vertical) } else { Ok(()) }
                }
                InputEvent::Key { name, down } => match map_key(&name) {
                    Some(k) => e.key(k, dir(down)),
                    None => Ok(()),
                },
            };
        }
        Ok(())
    });
    while let Some(Ok(m)) = pump.recv().await {
        if let Msg::Input(ev) = m {
            if tx.send(ev).is_err() {
                break;
            }
        }
    }
    drop(tx);
    let _ = worker.join();
    Ok(())
}

/// Controlling side. Blocks the calling task until the connection drops.
pub async fn capture(mut tx: Tx) -> Result<()> {
    let remote = Arc::new(AtomicBool::new(false));
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<InputEvent>();
    let r2 = remote.clone();
    std::thread::spawn(move || {
        let last: std::cell::Cell<Option<(f64, f64)>> = std::cell::Cell::new(None); // rdev::grab needs Fn, not FnMut
        let cb = move |ev: rdev::Event| -> Option<rdev::Event> {
            if let EventType::KeyPress(Key::ScrollLock) = ev.event_type {
                let now = !r2.load(Ordering::Relaxed);
                r2.store(now, Ordering::Relaxed);
                last.set(None);
                eprintln!("[tbridge] input -> {}", if now { "REMOTE" } else { "local" });
                return None;
            }
            if !r2.load(Ordering::Relaxed) {
                return Some(ev);
            }
            let (out, swallow) = match &ev.event_type {
                EventType::MouseMove { x, y } => {
                    let d = last.get().map(|(lx, ly)| InputEvent::Move { dx: (x - lx) as i32, dy: (y - ly) as i32 });
                    last.set(Some((*x, *y)));
                    (d, false)
                }
                EventType::KeyPress(k) => (Some(InputEvent::Key { name: format!("{k:?}"), down: true }), true),
                EventType::KeyRelease(k) => (Some(InputEvent::Key { name: format!("{k:?}"), down: false }), true),
                EventType::ButtonPress(b) | EventType::ButtonRelease(b) => {
                    let down = matches!(ev.event_type, EventType::ButtonPress(_));
                    let button = match b { Button::Left => 0, Button::Right => 1, _ => 2 };
                    (Some(InputEvent::Button { button, down }), true)
                }
                EventType::Wheel { delta_x, delta_y } => (Some(InputEvent::Wheel { dx: *delta_x, dy: *delta_y }), true),
            };
            if let Some(o) = out {
                let _ = ev_tx.send(o);
            }
            if swallow { None } else { Some(ev) }
        };
        if let Err(e) = rdev::grab(cb) {
            eprintln!("[tbridge] input capture failed: {e:?} (macOS: grant Accessibility; Linux: needs X11/evdev access)");
        }
    });
    while let Some(ev) = ev_rx.recv().await {
        tx.send(&Msg::Input(ev)).await?;
    }
    Ok(())
}
