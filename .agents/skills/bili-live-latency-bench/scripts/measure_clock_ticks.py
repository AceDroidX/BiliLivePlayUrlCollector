#!/usr/bin/env python3
"""Concurrent Bilibili live stream latency benchmark using on-screen clock second-tick edges."""

import argparse
import concurrent.futures
import os
import sqlite3
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone

TZ8 = timezone(timedelta(hours=8))
W, H = 96, 32
FRAME_BYTES = W * H
DEFAULT_ROI = "0.052:0.036:0.214:0.962"  # w:h:x:y as fractions of iw/ih
HEADERS = "Referer: https://live.bilibili.com/\r\nUser-Agent: Mozilla/5.0\r\n"


def parse_roi(roi_str: str) -> str:
    parts = roi_str.split(":")
    if len(parts) != 4:
        raise ValueError(f"invalid --roi '{roi_str}', expected w:h:x:y")
    w, h, x, y = parts
    return f"crop=iw*{w}:ih*{h}:iw*{x}:ih*{y}"


def write_pgm(path: str, raw: bytes) -> None:
    with open(path, "wb") as f:
        f.write(f"P5\n{W} {H}\n255\n".encode() + raw)


def select_streams(conn: sqlite3.Connection, session_id: int | None, stream_ids: list[int] | None):
    cur = conn.cursor()
    if session_id is None:
        row = cur.execute("SELECT id FROM live_sessions ORDER BY live_time DESC LIMIT 1").fetchone()
        if not row:
            raise RuntimeError("no live_sessions found in database")
        session_id = row[0]

    if stream_ids:
        placeholders = ",".join("?" for _ in stream_ids)
        rows = cur.execute(
            f"""
            SELECT id, format_name, codec_name, suffix, current_qn, primary_url
            FROM stream_variants
            WHERE session_id = ? AND id IN ({placeholders})
            ORDER BY format_name, is_origin DESC, codec_name, id
            """,
            [session_id, *stream_ids],
        ).fetchall()
    else:
        rows = cur.execute(
            """
            SELECT id, format_name, codec_name, suffix, current_qn, primary_url
            FROM stream_variants
            WHERE session_id = ? AND current_qn = 10000 AND seen_count > 1
            ORDER BY format_name, is_origin DESC, codec_name, id
            """,
            (session_id,),
        ).fetchall()
    return session_id, rows


def run_locate(row, roi_filter: str, out_dir: str) -> None:
    sid, fmt, codec, suffix, qn, url = row
    full_png = os.path.join(out_dir, "locate_full.png")
    bottom_png = os.path.join(out_dir, "locate_bottom.png")
    roi_png = os.path.join(out_dir, "locate_roi.png")

    cmd = ["ffmpeg", "-y", "-loglevel", "error", "-headers", HEADERS]
    if fmt in ("ts", "fmp4"):
        cmd += ["-live_start_index", "-1"]
    cmd += ["-fflags", "nobuffer", "-i", url, "-frames:v", "1", full_png]
    subprocess.run(cmd, timeout=15, check=True)

    subprocess.run(
        ["ffmpeg", "-y", "-loglevel", "error", "-i", full_png, "-vf", "crop=iw:ih*0.12:0:ih*0.88", bottom_png],
        check=True,
    )
    subprocess.run(
        ["ffmpeg", "-y", "-loglevel", "error", "-i", full_png, "-vf", f"{roi_filter},scale={W*3}:{H*3}", roi_png],
        check=True,
    )
    print(f"Located from stream #{sid} ({fmt}/{codec}/{suffix}, qn={qn}):")
    print(f"  bottom: {bottom_png}")
    print(f"  roi:    {roi_png}")


def track_ticks(row, roi_filter: str, duration: float, out_dir: str) -> str:
    sid, fmt, codec, suffix, qn, url = row
    tag = f"{sid}_{fmt}_{codec}_{suffix}"
    cmd = [
        "ffmpeg",
        "-loglevel",
        "error",
        "-rw_timeout",
        "6000000",
        "-headers",
        HEADERS,
    ]
    if fmt in ("ts", "fmp4"):
        cmd += ["-live_start_index", "-1"]
    cmd += [
        "-fflags",
        "nobuffer",
        "-flags",
        "low_delay",
        "-threads",
        "2",
        "-i",
        url,
        "-vf",
        f"{roi_filter},scale={W}:{H},format=gray",
        "-f",
        "rawvideo",
        "-pix_fmt",
        "gray",
        "pipe:1",
    ]

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    killer = threading.Timer(duration, proc.kill)
    killer.start()

    prev_mask = None
    ticks = []
    last_raw = None
    last_t = None
    frame_count = 0

    try:
        while True:
            raw = proc.stdout.read(FRAME_BYTES)
            if len(raw) < FRAME_BYTES:
                break
            now = time.time()
            frame_count += 1
            mask = bytearray(1 if raw[y * W + x] > 180 else 0 for y in range(H) for x in range(W - 28, W))
            if prev_mask is not None:
                diff = sum(a != b for a, b in zip(prev_mask, mask))
                if diff >= 18 and (not ticks or now - ticks[-1][0] > 0.35):
                    dt = now - ticks[-1][0] if ticks else 0.0
                    ticks.append((now, dt, diff, frame_count))
                    last_raw = raw
                    last_t = now
            prev_mask = mask
    finally:
        killer.cancel()
        if proc.poll() is None:
            proc.kill()
        err = proc.stderr.read().decode(errors="replace").strip()
        proc.wait()

    png_path = None
    if last_raw is not None:
        pgm = os.path.join(out_dir, f"{tag}_last.pgm")
        png_path = os.path.join(out_dir, f"{tag}_last.png")
        write_pgm(pgm, last_raw)
        subprocess.run(["convert", pgm, "-scale", "300%", png_path], check=True)

    lines = [f"=== {tag} (qn={qn}, frames={frame_count}, ticks={len(ticks)}) ==="]
    if err and frame_count == 0:
        lines.append(f"  ERR: {err[:180]}")
    for t, dt, diff, fc in ticks[-6:]:
        s = datetime.fromtimestamp(t, TZ8).strftime("%H:%M:%S.%f")[:-3]
        lines.append(f"  tick @ {s} (dt={dt:.3f}s, diff={diff}, frame={fc})")
    if last_t:
        s = datetime.fromtimestamp(last_t, TZ8).strftime("%H:%M:%S.%f")[:-3]
        lines.append(f"  LAST: {png_path} @ {s}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Bilibili live stream clock-tick latency benchmark")
    parser.add_argument("--db", default="data/collector.db", help="Path to collector SQLite DB")
    parser.add_argument("--session-id", type=int, default=None, help="Target live_sessions.id (default: latest)")
    parser.add_argument("--stream-ids", default="", help="Comma-separated stream_variants.id list")
    parser.add_argument("--roi", default=DEFAULT_ROI, help="Normalized clock crop w:h:x:y")
    parser.add_argument("--duration", type=float, default=15.0, help="Capture duration in seconds")
    parser.add_argument("--out-dir", default="/tmp/bili_clock_bench", help="Output directory for PNGs")
    parser.add_argument("--locate", action="store_true", help="Capture 1 frame to verify clock ROI only")
    args = parser.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)
    roi_filter = parse_roi(args.roi)
    stream_ids = [int(x.strip()) for x in args.stream_ids.split(",") if x.strip()] if args.stream_ids else None

    conn = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    session_id, rows = select_streams(conn, args.session_id, stream_ids)
    if not rows:
        raise SystemExit(f"no matching stream variants found for session {session_id}")

    print(f"Session #{session_id} | {len(rows)} stream(s): {[(r[0], r[1], r[2], r[3], r[4]) for r in rows]}")

    if args.locate:
        run_locate(rows[0], roi_filter, args.out_dir)
        return

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(len(rows), 10)) as ex:
        futs = [ex.submit(track_ticks, row, roi_filter, args.duration, args.out_dir) for row in rows]
        for fut in futs:
            print(fut.result())


if __name__ == "__main__":
    main()
