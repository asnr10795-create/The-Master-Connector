//! Wire protocol. Every frame carries exactly one `Msg`.
use serde::{Deserialize, Serialize};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const DEFAULT_PORT: u16 = 7420;
pub const DISCOVERY_PORT: u16 = 7421;

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Services {
    pub files: bool,
    pub exec: bool,
    pub clipboard: bool,
    pub input: bool,
    pub forward: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct GpuInfo {
    pub name: String,
    pub vram_total: Option<u64>,
    pub vram_used: Option<u64>,
    /// Apple Silicon etc.: GPU shares system RAM.
    pub unified_memory: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct NodeInfo {
    pub id: String,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub version: String,
    pub cpu_brand: String,
    pub cpu_cores: u32,
    pub ram_total: u64,
    pub ram_available: u64,
    pub gpus: Vec<GpuInfo>,
    pub services: Services,
    pub pool_capacity: u64,
    pub pool_used: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Entry {
    pub path: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MemBlockInfo {
    pub id: u64,
    pub size: u64,
    pub persist: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum InputEvent {
    Move { dx: i32, dy: i32 },
    Button { button: u8, down: bool },
    Wheel { dx: i64, dy: i64 },
    Key { name: String, down: bool },
}

#[derive(Serialize, Deserialize)]
pub enum Msg {
    // generic
    Ok,
    Err(String),
    Ping(u64),
    Pong(u64),
    Info,
    InfoReply(NodeInfo),

    // files
    List { path: String, recursive: bool },
    Listing(Vec<Entry>),
    Stat { path: String },
    StatReply(Option<Entry>),
    Mkdir { path: String },
    Remove { path: String, recursive: bool },
    PutOpen { path: String, size: u64 },
    BlockHashes { path: String, block: u32, partial: bool },
    Hashes(Vec<[u8; 32]>),
    WriteStream { path: String },
    Chunk {
        offset: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    StreamEnd,
    PutFinish { path: String, size: u64, mtime: i64, hash: [u8; 32] },
    ReadRange { path: String, offset: u64, len: u64, chunk: u32 },
    RangeEnd,
    HashFile { path: String },
    Hash([u8; 32]),

    // bench
    Blob(#[serde(with = "serde_bytes")] Vec<u8>),
    BenchUp,
    BenchDown { bytes: u64, chunk: u32 },

    // remote RAM pool
    MemAlloc { size: u64, persist: bool },
    MemId(u64),
    MemWrite {
        id: u64,
        offset: u64,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    MemRead { id: u64, offset: u64, len: u64 },
    MemData(#[serde(with = "serde_bytes")] Vec<u8>),
    MemFree { id: u64 },
    MemList,
    MemListing(Vec<MemBlockInfo>),

    // remote exec
    Exec { program: String, args: Vec<String>, cwd: Option<String>, shell: bool },
    ExecOut {
        stderr: bool,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    ExecStdin(#[serde(with = "serde_bytes")] Vec<u8>),
    ExecStdinEof,
    ExecExit(i32),

    // TCP tunnel (used to carry e.g. llama.cpp RPC, ssh, any TCP service)
    Forward { host: String, port: u16 },
    Data(#[serde(with = "serde_bytes")] Vec<u8>),
    Eof,

    // clipboard / input sharing
    ClipSync,
    ClipSet(String),
    InputSync,
    Input(InputEvent),
}
