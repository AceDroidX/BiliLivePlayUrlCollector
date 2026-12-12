# BiliLivePlayUrlCollector

B 站直播流通常在开播后几分钟内从**真原画**（`suffix=origin`）切换为**二压原画**（`bluray` / `prohevc` / `proav1` 等）。本项目使用 Rust 实现了一个长连接事件驱动的多房间直播播放地址实时采集器，并内置轻量只读 HTTP API 与零构建 Web 控制台。

## Workspace 结构

- [`crates/bilibili-live-ws`](crates/bilibili-live-ws)：独立可复用的 B 站直播弹幕长连接 Rust 库（转写自 `simon300000/bilibili-live-ws`）
  - 支持 WebSocket（`LiveWs` / `KeepLiveWs`）与 TCP（`LiveTcp` / `KeepLiveTcp`）
  - 支持 Zlib（Proto 2）与 Brotli（Proto 3）递归解包、30s 心跳、45s 看门狗超时与指数退避重连
  - 支持 WS 自定义握手头与 HTTP CONNECT 代理隧道（含 `NO_PROXY` 与 Basic 认证）
  - 可选 Cargo features：`ws`、`tcp`、`extra`（含 WBI 签名与 `get_conf_with_wbi`），`--no-default-features` 可作为纯协议编解码库使用
- [`crates/collector`](crates/collector)：多房间直播流采集器、SQLite 持久化、Axum 只读 HTTP API 与内嵌 Web 前端
  - 长连接监听 `LIVE` / `PREPARING` / `ROOM_CHANGE` 事件并落库 `room_events`
  - 三态轮询调度：`Offline`（低频兜底，默认 300s）→ `LiveFast`（开播/中途断流重推 `LIVE` 立即抓流并 10s 高频轮询）→ `LiveDegraded`（变为二压流自动降频至 60s）
  - 按流变体去重更新 `stream_variants`，仅在新场次或新变体出现时留存 `raw_snapshots`
  - 单二进制内嵌零构建 Web 控制台（访问 `/`），支持真原画高亮、过期倒计时、一键复制主备 CDN URL 及 `mpv` / `ffmpeg` 命令

## 快速开始

1. 复制并编辑配置：

```bash
cp config.example.toml config.toml
cp .env.example .env
```

在 `.env` 中填入 B 站账号 Cookie（`cookie=buvid3=...; SESSDATA=...; DedeUserID=...`），在 `config.toml` 中配置监控房间号 `rooms`。

2. 启动采集器：

```bash
cargo run --release --bin collector
```

3. 浏览器打开 `http://127.0.0.1:8080/` 即可查看监控看板、历史场次、流变体与长连接事件时间线。

## 配置说明（`config.toml` & 环境变量）

| `config.toml` 字段 | 环境变量覆盖 | 默认值 | 说明 |
|---|---|---|---|
| `database_url` | `DATABASE_URL` | `sqlite://data/collector.db` | SQLite 数据库路径（自动启用 WAL） |
| `rooms` | `ROOMS`（逗号分隔） | `[]` | 监控的直播间 ID 列表 |
| `poll_interval_secs` | `POLL_INTERVAL_SECS` | `10` | 真原画捕获 / 重推流高频轮询间隔（秒） |
| `degraded_poll_interval_secs` | `DEGRADED_POLL_INTERVAL_SECS` | `60` | 变为二压流后的降频轮询间隔（秒） |
| `fallback_poll_interval_secs` | `FALLBACK_POLL_INTERVAL_SECS` | `300` | 未开播兜底巡检间隔（秒，`0` 关闭） |
| `save_raw_snapshots` | `SAVE_RAW_SNAPSHOTS` | `true` | 是否在新场次/新变体时留存原始 JSON |
| `use_system_proxy` | `USE_SYSTEM_PROXY` | `true` | HTTP 与 WS 客户端是否遵循系统代理环境变量 |
| `ws_transport` | `WS_TRANSPORT` | `"ws"` | 长连接传输协议（`"ws"` 或 `"tcp"`） |
| `http.bind` | `HTTP_BIND` | `"127.0.0.1:8080"` | HTTP API 与 Web 前端监听地址 |
| `http.api_token` | `API_TOKEN` | 无 | 可选 Bearer Token / `X-API-Key` 鉴权 |
| - | `cookie` / `COOKIE` | 默认 `buvid3` | B 站登录 Cookie（缺失时降级游客模式并告警） |

## 只读 HTTP API

启用 `api_token` 时，`/api/*` 需携带 `Authorization: Bearer <token>` 或 `X-API-Key: <token>`（`/`、`/assets/*`、`/health` 免鉴权）：

- `GET /health`：服务健康状态与监控房间数
- `GET /api/rooms`：所有配置房间的实时运行态与最新场次摘要
- `GET /api/rooms/{room_id}/latest`：指定房间最新一场直播与全部流变体
- `GET /api/rooms/{room_id}/events?limit=50&offset=0`：长连接事件时间线
- `GET /api/sessions?room_id=&limit=20&offset=0`：分页查询历史直播场次
- `GET /api/sessions/{session_id}`：单场直播详情与全部流变体
- `GET /api/sessions/{session_id}/streams?is_origin=&protocol=&format=&codec=&suffix=`：条件筛选流变体
- `GET /api/sessions/{session_id}/snapshots?include_payload=false`：查询原始 JSON 快照

## 开发与测试

```bash
# 运行全部单元与集成测试
cargo test --workspace

# 检查代码格式与 Clippy
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# 检查 bilibili-live-ws 独立 Feature 组合
cargo check -p bilibili-live-ws --no-default-features
cargo test -p bilibili-live-ws --no-default-features --features ws
cargo test -p bilibili-live-ws --no-default-features --features tcp
cargo test -p bilibili-live-ws --no-default-features --features extra
```
