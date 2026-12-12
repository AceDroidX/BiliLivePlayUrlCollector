---
name: bili-live-latency-bench
description: >-
  Measures true end-to-end and relative latency across Bilibili live stream variants
  (FLV, HLS fMP4, HLS TS; origin vs bluray/prohevc/proav1) from SQLite collector.db
  using protocol metadata (#EXT-BILI-AUX / PDT) and 60fps on-screen digital clock
  second-tick edge detection. Use this skill when the user asks to benchmark, compare,
  or verify actual live stream latency across protocols or codecs.
---

# Bilibili Live Stream Latency Benchmark

Use this runbook to measure both protocol-level latency and true glass-to-glass visual latency across captured stream variants in `data/collector.db`.

## Prerequisites

1. A live session with active streams in `data/collector.db` (read-only access via `file:data/collector.db?mode=ro`).
2. `ffmpeg` and ImageMagick `convert` installed in the environment (only required for Method B visual clock-tick detection).
   - In Debian/Ubuntu containers behind a slow proxy, install `ffmpeg` directly from a fast mirror without proxy if missing.

## Method A: Fast Protocol-Level Probe (Zero Decoding)

For quick, zero-CPU comparison (especially `origin` vs `bluray` / `prohevc` / `proav1` transcoding delay):

- Call the collector's built-in probe endpoint:
  - `GET /api/sessions/{session_id}/probe` (probes all variants in a session, including expired ones, and computes `relative_to_origin_ms` from `fmp4` `#EXT-BILI-AUX` source PTS).
  - `GET /api/streams/{stream_id}/probe` (single stream).

## Method B: Millisecond Glass-to-Glass Clock-Tick Edge Detection

Use this when the streamer displays a fixed digital `HH:MM:SS` clock on screen and you need true end-to-end latency across FLV (`BSRS` resets FLV PTS to 0), fMP4, and TS.

### Step 1: Inspect Active Session & Locate Clock ROI

Run the helper script [measure_clock_ticks.py](./scripts/measure_clock_ticks.py) in `--locate` mode on one active stream to capture a full frame and test the normalized crop ROI (`w:h:x:y` as fractions of `iw`/`ih`):

```bash
python3 .agents/skills/bili-live-latency-bench/scripts/measure_clock_ticks.py \
  --db data/collector.db \
  --locate \
  --out-dir /tmp/clock_bench
```

Inspect the generated `locate_bottom.png` and `locate_roi.png` with `read_file` to verify the crop tightly frames the `HH:MM:SS` digital clock (default `--roi 0.052:0.036:0.214:0.962` fits bottom-left 7-segment clocks across both 1440p and 1080p).

### Step 2: Run Concurrent Second-Tick Edge Capture

Run the script across target streams (defaults to latest live session's active `qn=10000` streams):

```bash
python3 .agents/skills/bili-live-latency-bench/scripts/measure_clock_ticks.py \
  --db data/collector.db \
  --duration 15 \
  --out-dir /tmp/clock_bench
```

Optional flags:
- `--session-id <ID>`: target a specific session (defaults to latest session).
- `--stream-ids 10,12,16,20,24`: explicit comma-separated `stream_variants.id` list.
- `--roi <w:h:x:y>`: normalized crop box for the clock.

What the script does:
1. Launches one bounded `ffmpeg` pipeline per stream (`-rw_timeout 6000000`, `-fflags nobuffer`, `-flags low_delay`, `-live_start_index -1` for HLS, hard watchdog timer).
2. Pipes `96x32` grayscale frames into Python and monitors thresholded white-pixel flips in the rightmost digit (`SS` ones digit) with a 350ms debounce.
3. Records every second-tick arrival timestamp `T_recv` (UTC+8, millisecond precision), inter-tick `dt`, pixel `diff` fingerprint, and frame index (60 frames = 1.000s at 60fps).
4. Saves the last detected tick frame as a 3× upscaled PNG (`*_last.png`).

### Step 3: Anchor Absolute Seconds & Compute Latency

1. Open each stream's `*_last.png` using `read_file` to read the exact `HH:MM:SS` displayed on the last tick frame.
2. Walk backwards 1 second per steady-state tick (ignoring the initial 2–3s cached GOP burst where `dt < 0.7s`).
3. Compute each tick's true latency `T_recv - T_screen.000`, average the steady-state ticks (typically 4–5 consecutive seconds), and compute relative deltas against `flv/avc/origin`.

## Known Bilibili Stream Caveats

- **Transient initial push**: Within 1–2s of going live, Bilibili may emit a short-lived stream name that later returns `HTTP 404` or times out; prefer variants with `seen_count > 1` or verify `HTTP 200` via `/api/sessions/{id}/probe` first.
- **`BSRS` FLV**: Resets FLV tag timestamps to `0` on connect; only visual clock-tick detection (or `TLSS` nodes) yields absolute latency for FLV.
- **`flv/hevc/prohevc`**: Uses legacy Chinese non-standard FLV CodecID=12; upstream `ffmpeg` cannot decode it (`no decoder found for: none`).
- **`fmp4/av1/proav1`**: Upstream `ffmpeg` + `libdav1d` may fail with `Error parsing OBU data`; use `#EXT-BILI-AUX` from Method A to compare its PTS delay.
- **HLS TS**: Uses ~4.17s segments, so ticks arrive in ~4s bursts rather than smooth 1s intervals.
