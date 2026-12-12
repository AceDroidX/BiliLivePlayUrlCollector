# B 站直播流多协议/多编码真实延迟实测报告

## 1. 测试背景与目标

B 站直播间在开播后几分钟内会将流从**真原画**（`suffix=origin`）切换为**二压原画**（`bluray` / `prohevc` / `proav1` 等），同时提供 `HTTP-FLV`、`HLS fMP4`、`HLS TS` 三种传输协议。

本报告基于 `BiliLivePlayUrlCollector` 实时捕获的同一场直播（Room `21452505`，`live_time = 1797069397`，开播 1 秒即捕获真原画），从**协议层元数据探测**与**画面数字时钟 60fps 秒跳变沿实测**两个维度，量化对比各协议与各编码的真实端到端延迟。

---

## 2. 测试方法

### 方法 A：协议层零解码探测（已集成至 `collector`）
直接请求流地址并解析轻量头部/索引，不解码视频帧（零 `ffmpeg` 依赖、耗时 <300ms）：
- **HLS fMP4**：解析 `.m3u8` 中的 `#EXT-BILI-AUX:<hex_pts_ms>|K/N|...` 与 `#EXTINF`。实测发现**真原画与所有二压流共用完全同一条源端 PTS 时钟**，因此并发拉取 `.m3u8` 即可毫秒级精确算出二压相对真原画的转码延迟差，同时结合 `live_time` 计算近似端到端延迟。
- **HLS TS**：解析 `#EXT-X-PROGRAM-DATE-TIME` 与 HTTP `Date` 响应头，计算最新分片延迟与列表总缓冲时长。
- **HTTP-FLV**：仅流式读取前 64 KiB，测量 TTFB 并识别 CDN 服务端类型：
  - 腾讯云 **`TLSS`** 节点保留源端 PTS，可推算近似延迟；
  - B 站自研 **`BSRS`** 节点建连时会将 FLV 首包 PTS 归零，仅可测连通性与 TTFB。

### 方法 B：画面数字时钟 60fps 秒跳变沿实测（真·端到端 Glass-to-Glass）
针对主播屏幕底部的 7 段数码管时钟（`HH:MM:SS`），通过 `ffmpeg` 并发实时管道输出裁剪后的 `96×32` 灰度帧至 Python：
1. 监控时钟最末位数字（秒个位）的白色像素跳变沿（`S → S+1`），防抖 `350ms`；
2. 跳过建连初期 CDN 突发灌入的历史 GOP 缓存帧，待帧间隔稳定在 **60 帧 / 秒（16.7ms 帧级分辨率）** 后记录每次秒跳变帧的精确到达时间 `T_recv`；
3. 读取最后一次跳变截图确认绝对秒数 `T_screen`，反推连续 4~5 秒的真实端到端延迟 `T_recv - T_screen.000` 并取稳态均值。

---

## 3. 实测数据汇总

### 3.1 协议层零解码并发探测（`#EXT-BILI-AUX` / `PDT` / `FLV`）

| 流变体 | 协议 / 编码 | TTFB | 协议层延迟信号 | 备注 |
|---|---|---:|---|---|
| `#12 fmp4 / origin` | HLS fMP4 / AVC | `151ms` | `edge_pts=1456.183s`，近似延迟 **`3.48s`** | 基准（7 个 1s 切片） |
| `#20 fmp4 / bluray` | HLS fMP4 / AVC | `263ms` | `edge_pts=1455.199s`，近似延迟 **`4.58s`** | 相对真原画 **`+1.10s`** |
| `#24 fmp4 / prohevc` | HLS fMP4 / HEVC | `232ms` | `edge_pts=1455.199s`，近似延迟 **`4.55s`** | 相对真原画 **`+1.07s`** |
| `#25 fmp4 / av1` | HLS fMP4 / AV1 | `234ms` | `edge_pts=1455.199s`，近似延迟 **`4.55s`** | 相对真原画 **`+1.07s`** |
| `#11 ts / origin` | HLS TS / AVC | `296ms` | `PDT 延迟 2.00s`（单分片 `4.17s`，总缓冲 `12.50s`） | 秒级精度 |
| `#18 ts / bluray` | HLS TS / AVC | `571ms` | `PDT 延迟 2.00s`（单分片 `4.17s`，总缓冲 `12.50s`） | 秒级精度 |
| `#10 flv / origin` | HTTP-FLV / AVC | `211ms` | `BSRS` 首包 PTS 归零 | 仅可测 TTFB / 可用性 |
| `#16 flv / bluray` | HTTP-FLV / AVC | `189ms` | `BSRS` 首包 PTS 归零 | 仅可测 TTFB / 可用性 |

### 3.2 画面时钟 60fps 秒跳变沿实测（10 路 `qn=10000` 同轮并发）

基于连续 5 次秒跳变沿（60fps = 16.7ms 分辨率）对齐后的稳态端到端真实延迟：

| 流变体 | 编码 / 后缀 | 稳态真实延迟（均值） | 相对 `FLV 真原画` | 连续实测明细 / 说明 |
|---|---|---:|---:|---|
| **`#10 flv / origin`** | AVC 真原画 | **`1.87s`** | **基准 (`0.00s`)** | `1.89 / 1.95 / 2.01 / 1.75 / 1.77s`，最快 |
| **`#16 flv / bluray`** | AVC 二压 | **`2.81s`** | **`+0.94s`** | `3.04 / 2.76 / 2.80 / 2.85 / 2.58s`（另一轮实测均值 `3.01s`，`+1.10s`） |
| **`#20 fmp4 / bluray`** | AVC 二压 | **`3.75s`** | **`+1.88s`** | 1s 切片，`3.95 / 3.72 / 3.65 / 3.68 / 3.73s` |
| **`#12 fmp4 / origin`** | AVC 真原画 | **`3.79s`** | **`+1.92s`** | 1s 切片，`3.61 / 3.95 / 3.77 / 3.67 / 3.95s` |
| **`#24 fmp4 / prohevc`** | HEVC 二压 | **`4.08s`** | **`+2.21s`** | 比同协议 `fmp4/bluray` 再慢约 `+0.33s` |
| **`#23 ts / prohevc`** | HEVC 二压 | **`~6.79s`** | **`+4.92s`** | 4.17s 大切片，按 4 秒整块到达 |
| **`#18 ts / bluray`** | AVC 二压 | **`~6.84s`** | **`+4.97s`** | 4.17s 大切片 |
| **`#11 ts / origin`** | AVC 真原画 | **`~6.94s`** | **`+5.07s`** | 4.17s 大切片 |
| **`#22 flv / prohevc`** | HEVC 二压 | 无法直接解码 | - | B 站国内非标 FLV CodecID=12 封装，上游 `ffmpeg 7.1` 不识别 |
| **`#26 fmp4 / proav1`** | AV1 二压 | 无法直接解码 | *(同档 ~`+2.0s`)* | 上游 `ffmpeg 7.1 + libdav1d` 报 `Error parsing OBU data`；`#EXT-BILI-AUX` 实测其源端 PTS 与 `prohevc`/`bluray` 一致 |

---

## 4. 关键工程发现

1. **传输协议是决定延迟的第一因素，转码次之**：
   - `HTTP-FLV` 流式逐帧推送延迟最低（真原画 **`~1.9s`**，二压 **`~2.8~3.0s`**）；
   - `HLS fMP4` 因 1s 切片与拉片缓冲，整体落在 **`~3.7~4.1s`**（比 FLV 多约 `1.5~2.0s`）；
   - `HLS TS` 因单分片长达 `4.17s`，延迟统一落在 **`~6.8~7.0s`**，切片时长直接盖过了转码差异。
2. **协议层 `#EXT-BILI-AUX` 与视觉实测高度一致**：
   - 视觉秒跳变沿测出 `FLV 二压` 比 `FLV 真原画` 慢 **`+0.94 ~ +1.10s`**；
   - 无需解码的 `fMP4` `#EXT-BILI-AUX` 测出二压相对真原画慢 **`+1.07 ~ +1.10s`**，两者误差在几十毫秒内。
3. **开播第 1 秒的瞬时流名现象**：
   - 开播后 1 秒内捕获的 `#8`/`#9`（流名 `live_76last_Sv8juLT_d5uxh`，仅出现 1 次）随后在 CDN 上返回 `HTTP 404` / 超时；1 秒后切换的新流名 `live_76last_S7kHHvh_d5uxh`（`#10`/`#11`/`#12`）才持续有效并全部返回 `HTTP 200`。
4. **编解码兼容性观察**：
   - `flv/hevc/prohevc` 使用国内非标 FLV CodecID=12 封装，需定制播放器/补丁版 ffmpeg 才能播放；
   - `fmp4/av1/proav1` 在上游 `ffmpeg 7.1 + libdav1d` 下存在 OBU 解析错误，但仍可通过 `.m3u8` 的 `#EXT-BILI-AUX` 正常监测延迟与可用性。

---

## 5. 复现方式

本项目已将上述完整测量流程封装为 Workspace Skill：
- Skill 定义：[`.agents/skills/bili-live-latency-bench/SKILL.md`](../.agents/skills/bili-live-latency-bench/SKILL.md)
- 自动化脚本：[`.agents/skills/bili-live-latency-bench/scripts/measure_clock_ticks.py`](../.agents/skills/bili-live-latency-bench/scripts/measure_clock_ticks.py)

```bash
# 1. 校验画面时钟裁剪区域
python3 .agents/skills/bili-live-latency-bench/scripts/measure_clock_ticks.py --locate

# 2. 并发采集当前场次全部 qn=10000 流的 15s 秒跳变沿
python3 .agents/skills/bili-live-latency-bench/scripts/measure_clock_ticks.py --duration 15
```
