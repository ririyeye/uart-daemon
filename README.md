# uart-daemon

独占采集一块或多块串口，把收到的字节按时间写进 SQLite，并提供一个网页终端。

一个进程统一管理多路串口：每路打开的串口各有独立的采集线程和写库线程，原始字节打上墙上时钟和单调时钟后放入内存队列，微批入库后再广播给网页。网页只是这些字节的三种看法——终端、日志、Hex——不改变采集本身。

## 功能

- **独占串口**：默认排他打开，避免两个进程抢同一块板卡；Unix 可用 `--shared` 关闭独占，Windows COM 口只支持独占。
- **原始字节入库**：`chunks` 表保存每批读/写的字节和时间；`lines` 表用偏移指回 `chunks`，文本行是有损 UTF-8，二进制内容不丢。
- **两种时间**：`ts_wall_ns` 给人看（可能被 NTP 调整），`ts_mono_ns` 用来量间隔。
- **网页三种视图**：终端（xterm.js）、带时间的日志（支持翻页器和上翻）、每批字节的 Hex。
- **实时与补历史**：WebSocket 推送实时数据，重连或切会话时从数据库补最近一段，按行 ID 和 chunk ID 去重。
- **发送**：网页底栏发送一行（CR/LF/CRLF 可选），点进终端后按键直接写到串口。
- **多串口并发采集**：可同时打开多个串口各自独立采集入库；关闭或重开其中一路不影响其他正在采集的串口。
- **状态保持**：记住各串口的参数以及退出前打开着的串口，下次启动自动尝试恢复。
- **热插拔**：自动刷新串口列表，板卡插拔后不用重启。
- **供程序/LLM 调用的 HTTP 接口**：`/api/llm/status`、`/api/llm/ports`、`/api/llm/start`、`/api/llm/stop`、`/api/llm/send`、`/api/llm/lines`、`/api/llm/history`，用 `GET /api/llm` 获取用法。
- **磁盘有上限**：数据库默认超过 4 GB 后从最早记录开始删除约 500 MB。可用 `--db-max` 改上限。

## 构建与运行

支持 Linux 和 Windows 原生运行。需要 Rust 和 C 编译工具链（SQLite 随程序编译；Windows MSVC 可使用 Visual Studio Build Tools 的「使用 C++ 的桌面开发」）。

Linux：

```sh
cargo build --release --locked
./target/release/uart-daemon --device /dev/ttyUSB0 --baud 115200
```

Windows（PowerShell，`COM10` 换成设备管理器里的实际端口号）：

```powershell
cargo build --release --locked
.\target\release\uart-daemon.exe --device COM10 --baud 115200
```

默认监听 `127.0.0.1:48710`，浏览器打开 <http://127.0.0.1:48710/>。不传 `--device` 时在网页里选串口，或让 daemon 恢复上次的参数。

切换网页里的串口只切换当前查看对象，不会中断任何串口的采集。工具栏显示所选串口的运行参数或上次保存的配置；点击「打开」会单独启动该串口采集（不会关闭其他正在采集的串口），点击「关闭」也只停止当前选中的串口。

常用参数：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--listen` | `127.0.0.1:48710` | 监听地址 |
| `--db` | `uart-data/uart.db` | SQLite 路径 |
| `--db-max` | `4G` | 数据库文件加上 WAL 的大小上限，例如 `8G`、`512MB` |
| `--device` | 无 | 启动后立即打开的串口（可重复传入多个） |
| `--baud` | `115200` | 波特率 |
| `--data-bits` | `8` | 5/6/7/8 |
| `--parity` | `none` | none/odd/even |
| `--stop-bits` | `1` | 1 或 2 |
| `--flow` | `none` | none/hardware/software |
| `--dtr` / `--rts` | 拉低 | 打开后拉高，默认拉低避免板卡复位 |
| `--shared` | 独占 | 不独占串口（仅 Unix） |

监听地址不是回环时，服务没有鉴权，同网段的人可以读写串口，daemon 会打印警告。

## 数据

默认数据库在 `uart-data/uart.db`（`/target`、`/uart-data` 已在 `.gitignore` 中）。三张表：

- `sessions`：每次打开串口的设备、波特率和帧格式。
- `chunks`：原始字节、墙上时钟、单调时钟。
- `lines`：文本行和它在 `chunks` 中的 `[start_off, end_off)`。

## 测试

```sh
cargo test --locked
cargo build --locked && python3 tests/e2e/sync.py
```

第一条在两个平台都可运行；Unix 还会通过 PTY 验证串口双向收发和 WebSocket 广播积压恢复。第二条是 Linux 端到端测试：自建两个 PTY、临时 SQLite 和 Chromium 实例，按编号核对日志 DOM、xterm 滚动缓冲和数据库内容。需要 Python 3、Node.js 和 Chromium/Chrome；找不到浏览器时用 `CHROME` 指定可执行文件路径。

有 Chrome 和 `uv` 时，`uv run tests/e2e/port_switch.py` 可在不接硬件的情况下验证网页切换串口、参数回显和开关按钮。也可用 `CHROME` 指定 Chromium 路径。

Windows 如有一对互连的虚拟或物理串口，可以额外验证实际 COM 收发、入库及关闭。把下面的端口号替换为这对端口：

```powershell
$env:UART_TEST_PORT = "COM10"
$env:UART_TEST_PEER = "COM11"
cargo test --locked com_pair_roundtrip -- --ignored
```

## 结构

```text
src/
  app/         会话开关；backlog.rs 组装网页重连时的最近一段
  capture.rs   串口 I/O 线程、内存队列、写库线程与微批入库
  serial.rs    串口配置；serial/unix.rs、serial/windows.rs 实现读取与唤醒
  db/          SQLite：schema、写入、按会话/设备查询、磁盘淘汰
  http/        HTTP API、LLM 接口、WebSocket、静态文件
  linebuf.rs   把字节流切成文本行
  bus.rs       实时事件广播
  hotplug.rs   串口热插拔扫描
  ports.rs     串口枚举
  config.rs    串口参数与校验
web/           网页；js/ 按状态、连接、视图、翻页、串口控件拆分
tests/e2e/     PTY + Chromium 端到端测试
```

更细的设计见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 许可

MIT OR Apache-2.0。
