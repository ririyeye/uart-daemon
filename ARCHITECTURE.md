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
