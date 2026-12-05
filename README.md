# tbridge

跨作業系統（Windows / macOS / Linux）、跨 CPU 架構（x86_64 / ARM64）的機器串聯軟體。
連線可走 **Thunderbolt 5、Thunderbolt 4（含 USB4）、USB 2.0**；單一執行檔，Rust 實作。

## 運作方式

TB／USB 線接上後，作業系統會把它變成一張虛擬網卡（IP 網路）。tbridge 跑在這張網卡上，
並依連線類型自動調整參數：

| 連線 | 標稱頻寬 | 並行連線數 | 區塊大小 | 壓縮 |
|---|---|---|---|---|
| Thunderbolt 5 | 80 Gbit/s | 8 | 4 MiB | 關 |
| Thunderbolt 4 / USB4 | 40 Gbit/s | 6 | 2 MiB | 關 |
| USB 2.0 | 480 Mbit/s（實測約 35–40 MB/s） | 1 | 256 KiB | LZ4（遇到不可壓縮資料自動停用） |
| 其他（乙太網路等） | – | 4 | 1 MiB | 關 |

`--link auto`（預設）會從連到對方的那張網卡判斷類型；也可手動指定 `--link tb5|tb4|usb2|lan`。
IP 層的實際速度會低於標稱值，取決於作業系統與驅動；用 `tbridge bench` 實測。

## 圖形介面

```bash
tbridge gui            # 啟動並自動開啟瀏覽器；--no-open 只印網址，--port 指定埠
```

在每台要被使用的機器上先執行 `tbridge serve`，再在你操作的那台執行 `tbridge gui`。介面包含：

- **機器**：加入／探索機器，顯示系統、CPU 架構、記憶體、GPU、連線類型（TB5／TB4／USB 2.0）、延遲、加密狀態與服務開關；每台可手動指定連線類型。
  - **檔案**：左本機、右對方的雙窗格，選取後按「上傳」「下載」，資料夾也可以，支援續傳與只傳變更的區塊。
  - **同步**：單向、反向或雙向，可「預覽」、鏡像刪除、定時自動再同步。
  - **執行指令**：在選定的機器上執行指令並即時看輸出。
  - **遠端記憶體**：查看對方捐出的記憶體池並量測速度。
  - **速度測試**：量測這條線的實際吞吐量與延遲。
- **算力池**：勾選候選機器，依系統／架構／主機名稱／GPU／記憶體條件預覽並挑選，再執行指令。
- **本機網路**：列出本機介面與偵測到的連線類型、探索線上機器。
- 底部「工作」區顯示所有傳輸與指令的進度、記錄，可取消。

安全：介面只綁 `127.0.0.1`，每次啟動產生隨機 token（網址中的 `?t=`），並檢查 Host 標頭，其他網頁無法操作它；配對金鑰只存在記憶體，可用 `TBRIDGE_KEY` 預先帶入，或在介面中輸入。機器清單存在 `~/.tbridge/gui.json`（不含金鑰）。
`tests/gui_e2e.py` 是用 Playwright 操作整個介面的測試腳本。

## 功能

| 指令 | 說明 |
|---|---|
| `serve` | 在這台機器啟動服務 |
| `discover` | 在所有已接上的連線上找對方 |
| `put` / `get` / `ls` | 傳檔，支援續傳與差異傳輸（只傳有變的區塊）、blake3 校驗、多條平行連線 |
| `sync` | 資料夾同步：`--mode push｜pull｜two-way`、`--delete`、`--dry-run`、`--watch 秒數` |
| `net status` / `net setup` | 檢查／設定 TB、USB 虛擬網卡的 IP（預設只印指令，加 `--apply` 才執行） |
| `exec` | 在對方機器執行指令（對方須 `serve --allow-exec`） |
| `forward -L` | 把本機 TCP 埠經由加密連線轉到對方的埠，可承載 SSH、資料庫、llama.cpp RPC 等 |
| `ram` | 把對方的記憶體當遠端記憶體區塊使用（`serve --ram-pool 8G`） |
| `pool nodes` / `pool run` | 查看各節點 CPU／RAM／GPU，並把工作派給最適合的節點 |
| `clip` | 雙向剪貼簿同步（`--features clipboard`） |
| `input` | 鍵盤滑鼠共享，**實驗性**（`--features input`） |

## 快速開始

```bash
cargo build --release                  # 要剪貼簿：--features clipboard
export TBRIDGE_KEY='兩台機器用同一組、至少 8 字元的配對金鑰'

# 1) 接線，建立網路（Thunderbolt 範例）
#    Linux:  sudo tbridge net setup thunderbolt0 10.77.0.1/24 --apply   （另一台用 .2）
#    macOS:  系統設定 > 網路 > Thunderbolt 橋接器，或 tbridge net setup "Thunderbolt Bridge" 10.77.0.2/24 --apply
#    Windows: 以系統管理員執行 tbridge net setup "<介面卡名稱>" 10.77.0.2/24 --apply
tbridge net status

# 2) 一台執行服務
tbridge serve --root ~/share --allow-exec --ram-pool 8G

# 3) 另一台使用
tbridge discover
tbridge info 10.77.0.1
tbridge bench 10.77.0.1
tbridge put 10.77.0.1 ./big.iso
tbridge sync 10.77.0.1 ./project project --mode two-way --watch 5
tbridge exec 10.77.0.1 -- uname -a
tbridge forward 10.77.0.1 -L 50052:127.0.0.1:50052
```

### USB 2.0 接線注意

- 兩台電腦之間需要 **USB 主機對主機的橋接線**（線中間有晶片），或讓其中一端以裝置模式運作（Android USB 網路共享／RNDIS、樹莓派 `g_ether` 等）。
- **不要用一般的 USB-A 對 USB-A 線**：5V 電源腳會互相短接，可能損壞兩端連接埠。
- Thunderbolt／USB4 的電腦對電腦連線需使用認證的 TB／USB4 線。

## 安全

- 配對金鑰經 SPAKE2 交換，不會在線上傳送，也無法從側錄的封包離線暴力破解；之後所有資料用 ChaCha20-Poly1305 加密並驗證。
- 金鑰錯誤的連線無法建立工作階段。
- 檔案服務被限制在 `--root` 內（擋 `..`、絕對路徑、符號連結逃逸）。
- `exec` 預設關閉；`forward` 預設只能連對方的 loopback。
- `--insecure-no-encrypt` 只有在**兩端都加**時才會關閉加密，僅適合信任的直連線且 CPU 成為瓶頸時使用。
- 尚未實作登入失敗的速率限制；請勿把 `serve` 暴露在不信任的網路上。

## RAM／GPU「串聯」的實際能力與限制

TB／USB 是網路，不是記憶體匯流排，所以無法把兩台機器的 RAM 或 VRAM 合併成一個位址空間。tbridge 提供的是實際可行的做法：

- **遠端 RAM 池**：把對方的閒置記憶體當作容量層（`tbridge ram`）。頻寬受限於連線，遠低於本機 DRAM；適合放冷資料或大型暫存，不適合當工作記憶體。`tbridge ram bench` 會量出你的連線實際值。
- **算力池**：`pool nodes` 盤點各機的 CPU、RAM、GPU（NVIDIA 用 nvidia-smi；AMD/Intel 讀 sysfs；macOS 用 system_profiler；Windows 用 CIM），`pool run` 依條件（需要 GPU、最低 RAM）挑節點執行。
- **分散式推論**：用 `forward` 把 llama.cpp RPC、exo 之類的工具的連接埠接到對方，由這些工具自己切分模型到多台機器的 GPU／RAM。

## 驗證狀態

在 Linux x86_64 上，端對端測試（`cargo test --release`）通過：TB5／TB4／USB2 三種設定檔的傳檔、續傳與差異傳輸、同步、
錯誤金鑰被拒、路徑穿越被擋、遠端指令、TCP 通道、RAM 池。

**尚未在真實硬體或其他平台驗證**：Windows、macOS、ARM64 的編譯與執行、各 OS 的連線類型偵測（TB 世代判斷為盡力而為，可用 `--link` 覆寫）、
實體 TB5／TB4／USB2 線的速度、`input` 功能（需 X11 開發套件才能在 Linux 編譯，此環境沒有）。
`.github/workflows/ci.yml` 會在 Windows／macOS／Linux 的 x86_64 與 ARM64 原生機器上建置並跑測試。

## 尚未包含

- Android／iPadOS 版本：核心是 Rust 函式庫，可嵌入行動 App，但 App 外殼與 FFI 尚未實作；iPadOS 對外接線網路的支援也有限，需另評估。
- 以螢幕邊緣切換的完整 KVM 體驗（目前 `input` 是用 ScrollLock 切換）。

## 選擇要用哪台機器

- 直接指定：所有指令（`exec`、`put`、`sync`、`ram`…）的第一個參數就是機器位址，想用哪台就連哪台。
- 先看有哪些機器：`tbridge pool nodes 10.77.0.1 10.77.0.2 10.78.0.1`，會列出主機名稱、OS、CPU 架構、可用 RAM、連線類型、GPU。
- 讓 tbridge 在多台之中挑：`tbridge pool run -p A -p B -p C [條件] -- 指令`
  - 條件：`--os linux|macos|windows`、`--arch x86_64|aarch64`、`--host 主機名稱`、`--need-gpu`、`--min-ram 16G`
  - 例：`tbridge pool run -p A -p B -p C --arch aarch64 --need-gpu -- ./train.sh`
  - 符合條件的有多台時，需要 GPU 就選顯示記憶體最大的，否則選可用 RAM 最多的。
- 注意：被選到的那台要有對應 OS／架構的程式。x86_64 的執行檔不能直接在 ARM 機器上跑，所以跨架構時請用 `--arch` 或 `--host` 指定，或在各機放好各自版本。

## 桌面應用程式（雙擊即用）

`tbridge-app` 是一個原生視窗程式（內嵌本機 GUI），金鑰與連線都在視窗裡設定，不需要開終端機。

| 系統 | 檔案 | 架構 |
|---|---|---|
| macOS | `tbridge-macos-universal.zip`（`tbridge.app`） | Intel + Apple Silicon 同一個檔 |
| Windows | `tbridge-windows-x64.zip`（`tbridge-app.exe`） | x64；Windows 11 ARM64 以內建模擬執行 |
| Linux | `tbridge-linux-x86_64.tar.gz` / `tbridge-linux-arm64.tar.gz` | Linux 無通用格式，需兩個檔；需安裝 `libwebkit2gtk-4.1` |

取得方式：GitHub → Actions → release → 該次執行的 Artifacts；或推送 `v0.1.0` 之類的 tag，會自動建立 Release。

注意：macOS 版未經 Apple 公證，第一次請右鍵 → 打開（或 系統設定 → 隱私權與安全性 → 仍要打開）。
Windows 可能出現 SmartScreen 提示，選「其他資訊 → 仍要執行」。
自行編譯：`cargo build --release --features app`（Linux 需 `libwebkit2gtk-4.1-dev libgtk-3-dev`）。
