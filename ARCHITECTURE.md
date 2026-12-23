# 架构

一个进程独占串口。原始字节进 SQLite，网页只是这些字节的不同看法。

```mermaid
flowchart LR
  browser["浏览器<br/>终端 / 日志 / Hex"]
  http["HTTP + WebSocket"]
  app["会话"]
  io["采集线程<br/>独占串口"]
  uart["UART"]
  db[("SQLite")]

  browser <-->|"打开、按键、最近一段"| http
  http <--> app
  app --> io
  io <-->|"读 / 写"| uart
  io -->|"chunk + 文本行"| db
  http -->|"历史、按时间查询"| db
  io -.->|"实时事件"| http
```

采集线程是唯一碰串口的地方。它每读到或写出一批字节，就打上时间并写入数据库，再广播给已经连上的网页。网页重连时先从数据库拉最近一段，再接上实时流。

`serial` 平台层负责打开设备、等待输入和唤醒采集线程。Unix 用 `poll` 同时等串口和本地套接字；Windows 读取 COM 驱动已缓冲的字节，无数据时等待写入或停止通知，每 10 ms 重新检查输入。Linux 监听 uevent 并定期核对设备列表，Windows 每秒枚举一次 COM 口。平台切换不改变 SQLite 格式或 WebSocket 协议。

## 库里的三张表

```mermaid
flowchart TB
  sessions["sessions<br/>哪次打开、哪块板、波特率和帧格式"]
  chunks["chunks<br/>原始字节 + 墙上时钟 + 单调时钟"]
  lines["lines<br/>文本行，用偏移指回 chunks"]

  sessions --> chunks
  chunks --> lines
```

顺序以 `id` 为准。`ts_wall_ns` 给人看，可能被 NTP 改掉；`ts_mono_ns` 用来量间隔。时间是用户态拿到这一批字节的时刻，不是每个 bit 的线路时间。

`lines.text` 是有损 UTF-8。内容字节在 `[start_off, end_off)`，不含换行；同一行可以跨多个 chunk。二进制仍完整留在 `chunks`。

## 网页上的三种看法

三种模式不改变采集，只是同一段记录的不同画法。

| 模式 | 看到的东西 |
| --- | --- |
| 终端 | 最近的原始字节，按终端显示 |
| 日志 | 带时间的文本行，以及它落在哪些 chunk |
| Hex | 每一批字节的时间和十六进制 |

日志上翻用最老可见行的 `id` 作排他游标，每页 200 行。「最近 / 当前」查询同一设备的全部会话，选定会话时只查该会话。实时日志默认保留最近 5000 行；移出画面的行只要还在库里，就能上翻取回。网页翻页器按同一套行游标跳到最早、上一页、下一页或指定页；跳页用从最早算起的行数，不用 `OFFSET`。终端按原始 chunk 的游标往前取字节，取到本次会话开头后才接上以前会话的文本。两个游标不能互换：一行可能横跨多个 chunk。用翻页器查看历史时，终端改显示该页文本，点「最新」或在可发送时输入，都会回到实时字节流。

WebSocket 先订阅广播，再读快照，分别按行 ID 和 chunk ID 去掉两者重叠的部分。广播积压时按原来的订阅目标和窗口大小重新取快照。网页只拼接有共同 ID 的缓存；窗口不重叠时向数据库补页，超出浏览器窗口的部分仍可手动上翻。切换订阅后，旧订阅的快照和未完成的翻页响应不能覆盖新视图。

上翻时保留正在看的位置。如果持续写入使固定的历史窗口达到缓存上限，网页会提示并暂停追加显示，daemon 不停止采集。点「返回最新」可恢复跟随当前选择的设备或会话。

## 无硬件回归
`cargo test --locked` 包含稀疏 ID 翻页和真实 WebSocket 广播积压恢复测试。Linux 上运行 `cargo build --locked && python3 tests/e2e/sync.py` 可再验证网页：测试自建两个 PTY、临时 SQLite 和 Chromium 实例，按编号核对日志 DOM、xterm 滚动缓冲和数据库。需要 Python 3、Node.js 和 Chromium；没有自动找到浏览器时，用 `CHROME` 指定可执行文件路径。
