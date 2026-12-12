const STORAGE_TOKEN_KEY = "bili_collector_api_token";
const STORAGE_THEME_KEY = "bili_collector_theme";
const REFRESH_INTERVAL_MS = 5000;
const SESSIONS_PAGE_SIZE = 20;
const EVENTS_PAGE_SIZE = 30;

const state = {
  autoRefresh: true,
  refreshTimer: null,
  activeTab: "sessions",
  rooms: [],
  selectedRoomId: "",
  sessions: [],
  sessionsPage: 0,
  selectedSessionId: null,
  selectedSessionDetail: null,
  streamFilters: {
    originOnly: false,
    protocol: "",
    format: "",
    codec: "",
  },
  expandedStreamIds: new Set(),
  probeResults: new Map(),
  probingSession: false,
  probingStreamIds: new Set(),
  events: [],
  eventsPage: 0,
  snapshots: [],
  selectedSnapshotIdx: 0,
  authModalOpen: false,
};

const $ = (id) => document.getElementById(id);

function escapeHtml(value) {
  if (value === null || value === undefined) return "";
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function getToken() {
  return localStorage.getItem(STORAGE_TOKEN_KEY) || "";
}

function setToken(token) {
  if (token) {
    localStorage.setItem(STORAGE_TOKEN_KEY, token);
  } else {
    localStorage.removeItem(STORAGE_TOKEN_KEY);
  }
}

function showToast(msg, isError = false) {
  const el = document.createElement("div");
  el.className = `toast${isError ? " err" : ""}`;
  el.textContent = msg;
  $("toastContainer").appendChild(el);
  setTimeout(() => el.remove(), 2600);
}

async function copyText(text, label = "已复制") {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
    } else {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      ta.remove();
    }
    showToast(label);
  } catch (err) {
    showToast(`复制失败: ${err.message}`, true);
  }
}

function formatTs(ts) {
  if (!ts) return "-";
  const d = new Date(ts * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function formatSinceLive(ts, liveTime) {
  if (!ts || !liveTime) return "";
  const diff = ts - liveTime;
  const sign = diff < 0 ? "-" : "+";
  const abs = Math.abs(diff);
  const h = Math.floor(abs / 3600);
  const m = Math.floor((abs % 3600) / 60);
  const s = abs % 60;
  if (h > 0) return ` (${sign}${h}h${m}m${s}s)`;
  if (m > 0) return ` (${sign}${m}m${s}s)`;
  return ` (${sign}${s}s)`;
}

function formatExpiry(expiresAt) {
  if (!expiresAt) return { text: "未知", cls: "muted" };
  const diff = expiresAt - Math.floor(Date.now() / 1000);
  if (diff <= 0) return { text: "已过期", cls: "expiry-expired" };
  const h = Math.floor(diff / 3600);
  const m = Math.floor((diff % 3600) / 60);
  const s = diff % 60;
  const text = h > 0 ? `剩余 ${h}h ${m}m` : `剩余 ${m}m ${s}s`;
  const cls = diff < 300 ? "expiry-soon" : "expiry-ok";
  return { text, cls };
}

function formatPollMode(mode) {
  if (mode === "live_fast") return { label: "10s 真原画捕获", cls: "badge-live" };
  if (mode === "live_degraded") return { label: "60s 二压降频", cls: "badge-degraded" };
  return { label: "未开播 / 兜底", cls: "badge-offline" };
}

function shellQuote(str) {
  return `'${String(str).replace(/'/g, `'\\''`)}'`;
}

function buildMpvCmd(url) {
  return `mpv --http-header-fields="Referer: https://live.bilibili.com/" ${shellQuote(url)}`;
}

function buildFfmpegCmd(url, formatName, roomId) {
  const ext = formatName === "flv" ? "flv" : "ts";
  const ts = Math.floor(Date.now() / 1000);
  return `ffmpeg -headers "Referer: https://live.bilibili.com/\\r\\n" -i ${shellQuote(url)} -c copy "room_${roomId}_${ts}.${ext}"`;
}

async function apiFetch(path) {
  const headers = {};
  const token = getToken();
  if (token) {
    headers["Authorization"] = `Bearer ${token}`;
  }

  const resp = await fetch(path, { headers });
  if (resp.status === 401) {
    openTokenModal("后端启用了鉴权（401 Unauthorized），请输入正确的 API Token。");
    throw new Error("Unauthorized");
  }
  if (!resp.ok) {
    const body = await resp.text().catch(() => "");
    throw new Error(`HTTP ${resp.status}: ${body || resp.statusText}`);
  }
  return resp.json();
}

// Theme
function initTheme() {
  const saved = localStorage.getItem(STORAGE_THEME_KEY) || "dark";
  applyTheme(saved);
}

function applyTheme(theme) {
  document.documentElement.setAttribute("data-theme", theme);
  localStorage.setItem(STORAGE_THEME_KEY, theme);
  $("btnTheme").textContent = theme === "dark" ? "浅色" : "深色";
}

// Token Modal
function openTokenModal(hint) {
  state.authModalOpen = true;
  if (hint) $("tokenModalHint").textContent = hint;
  $("tokenInput").value = getToken();
  $("tokenModal").classList.remove("hidden");
  $("tokenInput").focus();
}

function closeTokenModal() {
  state.authModalOpen = false;
  $("tokenModal").classList.add("hidden");
}

// Data Loading
async function loadHealth() {
  try {
    const data = await fetch("/health").then((r) => r.json());
    $("healthDot").className = "brand-dot ok";
    $("healthText").textContent = `正常 · ${data.monitored_rooms} 房间`;
  } catch {
    $("healthDot").className = "brand-dot err";
    $("healthText").textContent = "服务离线";
  }
}

async function loadRooms() {
  const rooms = await apiFetch("/api/rooms");
  state.rooms = rooms;
  syncRoomFilterOptions();
  renderRooms();
  $("lastSyncText").textContent = `上次同步 ${formatTs(Math.floor(Date.now() / 1000))}`;
}

function syncRoomFilterOptions() {
  const select = $("roomFilterSelect");
  const prev = state.selectedRoomId;
  const opts = ['<option value="">全部房间</option>'];
  for (const item of state.rooms) {
    const rid = String(item.runtime.room_id);
    const uname = item.latest_session?.uname ? ` · ${item.latest_session.uname}` : "";
    opts.push(`<option value="${escapeHtml(rid)}">${escapeHtml(rid + uname)}</option>`);
  }
  select.innerHTML = opts.join("");
  select.value = prev;
}

function renderRooms() {
  const grid = $("roomsGrid");
  if (!state.rooms.length) {
    grid.innerHTML = '<div class="empty-card">未配置监控房间</div>';
    return;
  }

  grid.innerHTML = state.rooms
    .map((item) => {
      const rt = item.runtime;
      const latest = item.latest_session;
      const isLive = rt.live_status === 1;
      const modeInfo = formatPollMode(rt.poll_mode);
      const selected = state.selectedRoomId === String(rt.room_id);

      const coverHtml = latest?.cover
        ? `<img class="room-cover" src="${escapeHtml(latest.cover)}" referrerpolicy="no-referrer" alt="cover" />`
        : `<div class="room-cover-placeholder mono">${escapeHtml(rt.room_id)}</div>`;

      const errHtml = rt.last_error
        ? `<div class="room-error">错误: ${escapeHtml(rt.last_error)}</div>`
        : "";

      return `
        <article class="room-card${selected ? " selected" : ""}" data-room-id="${escapeHtml(rt.room_id)}">
          <div class="room-card-top">
            ${coverHtml}
            <div class="room-info">
              <div class="room-title-row">
                <span class="room-uname">${escapeHtml(latest?.uname || `房间 ${rt.room_id}`)}</span>
                <span class="room-id">#${escapeHtml(rt.room_id)}</span>
              </div>
              <div class="room-title" title="${escapeHtml(latest?.title || "")}">${escapeHtml(latest?.title || "暂无标题")}</div>
              <div class="room-badges">
                <span class="badge ${isLive ? "badge-live" : "badge-offline"}">
                  ${isLive ? '<span class="pulse-dot"></span>直播中' : "未开播"}
                </span>
                <span class="badge ${modeInfo.cls}">${escapeHtml(modeInfo.label)}</span>
                <span class="badge ${rt.ws_connected ? "badge-ws-on" : "badge-ws-off"}">
                  ${rt.ws_connected ? "WS 在线" : "WS 断开"}
                </span>
              </div>
            </div>
          </div>
          ${errHtml}
          <div class="room-meta-footer mono">
            <span>人气 ${escapeHtml(rt.online)}</span>
            <span>轮询 ${escapeHtml(formatTs(rt.last_poll_at))}</span>
          </div>
        </article>
      `;
    })
    .join("");

  grid.querySelectorAll(".room-card").forEach((card) => {
    card.addEventListener("click", async () => {
      const rid = card.getAttribute("data-room-id");
      state.selectedRoomId = state.selectedRoomId === rid ? "" : rid;
      $("roomFilterSelect").value = state.selectedRoomId;
      state.sessionsPage = 0;
      state.eventsPage = 0;
      renderRooms();
      if (state.activeTab === "sessions") {
        await loadSessions(true);
      } else {
        await loadEvents();
      }
    });
  });
}

async function loadSessions(autoSelectFirst = false) {
  const params = new URLSearchParams({
    limit: String(SESSIONS_PAGE_SIZE),
    offset: String(state.sessionsPage * SESSIONS_PAGE_SIZE),
  });
  if (state.selectedRoomId) {
    params.set("room_id", state.selectedRoomId);
  }

  const rows = await apiFetch(`/api/sessions?${params.toString()}`);
  state.sessions = rows;
  renderSessionsList();

  if (rows.length > 0 && (autoSelectFirst || !state.selectedSessionId)) {
    await selectSession(rows[0].id);
  } else if (state.selectedSessionId) {
    await loadSelectedSessionDetail();
  }
}

function renderSessionsList() {
  const list = $("sessionsList");
  $("sessionsCount").textContent = `${state.sessions.length} 条`;
  $("sessionsPageInfo").textContent = `第 ${state.sessionsPage + 1} 页`;
  $("btnSessionsPrev").disabled = state.sessionsPage === 0;
  $("btnSessionsNext").disabled = state.sessions.length < SESSIONS_PAGE_SIZE;

  if (!state.sessions.length) {
    list.innerHTML = '<div class="empty-state">暂无直播场次</div>';
    return;
  }

  list.innerHTML = state.sessions
    .map((s) => {
      const active = s.id === state.selectedSessionId;
      const statusBadge = s.ended_at
        ? '<span class="badge badge-offline">已下播</span>'
        : '<span class="badge badge-live">直播中</span>';
      return `
        <div class="session-item${active ? " active" : ""}" data-session-id="${escapeHtml(s.id)}">
          <div class="session-item-meta">
            <span>#${escapeHtml(s.room_id)} · ${escapeHtml(s.uname || "未知主播")}</span>
            ${statusBadge}
          </div>
          <div class="session-item-title" title="${escapeHtml(s.title || "")}">${escapeHtml(s.title || "(无标题)")}</div>
          <div class="session-item-meta">
            <span>开播 ${escapeHtml(formatTs(s.live_time))}</span>
            <span>ID ${escapeHtml(s.id)}</span>
          </div>
        </div>
      `;
    })
    .join("");

  list.querySelectorAll(".session-item").forEach((el) => {
    el.addEventListener("click", () => {
      const id = Number(el.getAttribute("data-session-id"));
      selectSession(id);
    });
  });
}

async function selectSession(sessionId) {
  state.selectedSessionId = sessionId;
  renderSessionsList();
  await loadSelectedSessionDetail();
}

async function loadSelectedSessionDetail() {
  if (!state.selectedSessionId) return;
  const detail = await apiFetch(`/api/sessions/${state.selectedSessionId}`);
  state.selectedSessionDetail = detail;
  renderSessionDetail();
}

function renderSessionDetail() {
  const detail = state.selectedSessionDetail;
  const banner = $("sessionBanner");
  const filterBar = $("streamFilterBar");
  const list = $("streamsList");

  if (!detail) {
    banner.innerHTML = '<div class="empty-state">请选择一场直播查看流变体</div>';
    filterBar.classList.add("hidden");
    list.innerHTML = "";
    return;
  }

  const s = detail.session;
  const originCount = detail.streams.filter((v) => v.is_origin).length;
  banner.innerHTML = `
    <h3 class="banner-title">${escapeHtml(s.title || "(无标题)")}</h3>
    <div class="banner-meta">
      <span>房间 #${escapeHtml(s.room_id)}</span>
      <span>主播 ${escapeHtml(s.uname || "-")}</span>
      <span>分区 ${escapeHtml([s.parent_area_name, s.area_name].filter(Boolean).join(" / ") || "-")}</span>
      <span>开播 ${escapeHtml(formatTs(s.live_time))}</span>
      <span>${s.ended_at ? `下播 ${escapeHtml(formatTs(s.ended_at))}` : "进行中"}</span>
      <span class="${originCount > 0 ? "expiry-ok" : "muted"}">真原画 ${originCount} / 总计 ${detail.streams.length}</span>
    </div>
  `;
  filterBar.classList.remove("hidden");

  const f = state.streamFilters;
  const filtered = detail.streams.filter((v) => {
    if (f.originOnly && !v.is_origin) return false;
    if (f.protocol && v.protocol_name !== f.protocol) return false;
    if (f.format && v.format_name !== f.format) return false;
    if (f.codec && v.codec_name !== f.codec) return false;
    return true;
  });

  if (!filtered.length) {
    list.innerHTML = '<div class="empty-state">当前筛选条件下没有流变体</div>';
    return;
  }

  list.innerHTML = filtered
    .map((v) => {
      const exp = formatExpiry(v.expires_at);
      const res = v.width && v.height ? `${v.width}×${v.height}` : "-";
      const bitrate = v.origin_bitrate ? `${v.origin_bitrate} kbps` : "-";
      const expanded = state.expandedStreamIds.has(v.id);
      const probingOne = state.probingStreamIds.has(v.id) || state.probingSession;
      const probeHtml = renderProbeStrip(state.probeResults.get(v.id));

      const cdnHtml = expanded
        ? `<div class="cdn-list">
            ${v.url_info
              .map(
                (u, i) => `
              <div class="cdn-row">
                <span class="badge badge-suffix">#${i + 1} ${escapeHtml(u.cdn || "cdn")}</span>
                <span class="cdn-host" title="${escapeHtml(u.full_url)}">${escapeHtml(u.host)}</span>
                <button class="btn btn-sm btn-ghost btn-copy-cdn" data-stream-id="${v.id}" data-cdn-idx="${i}">复制 URL</button>
              </div>
            `
              )
              .join("")}
          </div>`
        : "";

      return `
        <div class="stream-card${v.is_origin ? " is-origin" : ""}">
          <div class="stream-head">
            <div class="stream-tags">
              ${
                v.is_origin
                  ? '<span class="badge badge-origin">★ 真原画 origin</span>'
                  : `<span class="badge badge-suffix">${escapeHtml(v.suffix || "unknown")}</span>`
              }
              <span class="badge badge-offline">${escapeHtml(v.protocol_name)}</span>
              <span class="badge badge-offline">${escapeHtml(v.format_name)}</span>
              <span class="badge badge-offline">${escapeHtml(v.codec_name)}</span>
              <span class="badge badge-offline" title="B 站画质代码（10000=原画、400=蓝光、250=超清、150=高清）"><span class="term-tip">qn</span>=${escapeHtml(v.current_qn)}</span>
            </div>
            <div class="stream-actions">
              <button class="btn btn-sm ${v.is_origin ? "btn-origin" : "btn-outline"} btn-copy-url" data-stream-id="${v.id}">复制主 URL</button>
              <button class="btn btn-sm btn-ghost btn-probe-one" data-stream-id="${v.id}" ${probingOne ? "disabled" : ""}>${probingOne ? "测速中..." : "测速"}</button>
              <button class="btn btn-sm btn-ghost btn-copy-mpv" data-stream-id="${v.id}">mpv</button>
              <button class="btn btn-sm btn-ghost btn-copy-ffmpeg" data-stream-id="${v.id}">ffmpeg</button>
              <button class="btn btn-sm btn-ghost btn-toggle-cdn" data-stream-id="${v.id}">
                ${expanded ? "收起节点" : `CDN (${v.url_info.length})`}
              </button>
            </div>
          </div>
          <div class="stream-metrics">
            <span>分辨率 ${escapeHtml(res)}</span>
            <span>码率 ${escapeHtml(bitrate)}</span>
            <span>捕获 ${escapeHtml(v.seen_count)} 次</span>
            <span>首见 ${escapeHtml(formatTs(v.first_seen_at) + formatSinceLive(v.first_seen_at, s.live_time))}</span>
            <span>更新 ${escapeHtml(formatTs(v.last_seen_at) + formatSinceLive(v.last_seen_at, s.live_time))}</span>
            <span class="${exp.cls}">${escapeHtml(exp.text)}</span>
          </div>
          ${probeHtml}
          <div class="stream-path" title="${escapeHtml(v.base_url)}">${escapeHtml(v.normalized_path)}</div>
          ${cdnHtml}
        </div>
      `;
    })
    .join("");

  const byId = new Map(filtered.map((v) => [v.id, v]));

  list.querySelectorAll(".btn-copy-url").forEach((btn) => {
    btn.addEventListener("click", () => {
      const v = byId.get(Number(btn.getAttribute("data-stream-id")));
      if (v) copyText(v.primary_url, "已复制主播放 URL");
    });
  });

  list.querySelectorAll(".btn-probe-one").forEach((btn) => {
    btn.addEventListener("click", () => {
      const id = Number(btn.getAttribute("data-stream-id"));
      probeSingleStream(id);
    });
  });

  list.querySelectorAll(".btn-copy-mpv").forEach((btn) => {
    btn.addEventListener("click", () => {
      const v = byId.get(Number(btn.getAttribute("data-stream-id")));
      if (v) copyText(buildMpvCmd(v.primary_url), "已复制 mpv 播放命令");
    });
  });

  list.querySelectorAll(".btn-copy-ffmpeg").forEach((btn) => {
    btn.addEventListener("click", () => {
      const v = byId.get(Number(btn.getAttribute("data-stream-id")));
      if (v) copyText(buildFfmpegCmd(v.primary_url, v.format_name, s.room_id), "已复制 ffmpeg 录制命令");
    });
  });

  list.querySelectorAll(".btn-toggle-cdn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const id = Number(btn.getAttribute("data-stream-id"));
      if (state.expandedStreamIds.has(id)) {
        state.expandedStreamIds.delete(id);
      } else {
        state.expandedStreamIds.add(id);
      }
      renderSessionDetail();
    });
  });

  list.querySelectorAll(".btn-copy-cdn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const v = byId.get(Number(btn.getAttribute("data-stream-id")));
      const idx = Number(btn.getAttribute("data-cdn-idx"));
      const item = v?.url_info?.[idx];
      if (item) copyText(item.full_url, `已复制节点 #${idx + 1} URL`);
    });
  });
}

// Stream Latency Probing
const TERM_TIPS = {
  TTFB: "Time To First Byte（首字节响应耗时）：从发起 HTTP 请求到收到 CDN 返回第一个字节的时间，反映网络与节点响应速度。",
  BSRS: "B 站自研直播流媒体服务端（Bilibili Simple RTMP/FLV Server）。建连时会将 FLV 首包 PTS 时间戳归零，因此无法直接从包头反推绝对延迟，但可正常测试连通性与 TTFB。",
  TLSS: "腾讯云直播流媒体服务端（Tencent Live Streaming Server）。保留源端原始 PTS 时间戳，FLV 流也可据此推算近似延迟。",
  PTS: "Presentation Time Stamp（显示时间戳）：音视频帧相对开播推流起点的毫秒时间戳。",
  APPROX_DELAY: "端到端近似延迟：按 (当前时间 - 开播时间 live_time - 最新媒体 PTS) 推算，可能受本机与 B 站服务器时钟差及 live_time 秒级精度影响。",
  PDT_DELAY: "基于 HLS TS 播放列表中 #EXT-X-PROGRAM-DATE-TIME 绝对时间标签与服务端 Date 响应头计算的最新分片延迟（秒级精度）。",
  REL_ORIGIN: "同一时刻对比该流与同场次 origin 真原画的源端 PTS 差值，可毫秒级精确反映二压转码额外引入的延迟（不受本机时钟偏差影响）。",
  PLAYLIST_BUF: "当前 HLS .m3u8 播放列表中所有 #EXTINF 分片时长之和，反映服务端当前切片窗口的总缓冲时长。",
};

function tipHtml(label, tipKey) {
  return `<span class="term-tip" title="${escapeHtml(TERM_TIPS[tipKey] || "")}">${escapeHtml(label)}</span>`;
}

function formatMsAsSec(ms) {
  return `${(ms / 1000).toFixed(2)}s`;
}

function renderProbeStrip(p) {
  if (!p) return "";
  if (!p.ok) {
    return `
      <div class="probe-strip probe-err">
        <span class="badge badge-ws-off">不可用 ${escapeHtml(p.http_status ? `HTTP ${p.http_status}` : "ERR")}</span>
        <span>${tipHtml("TTFB", "TTFB")} ${escapeHtml(p.ttfb_ms)}ms</span>
        <span>${escapeHtml(p.error || "连接失败")}</span>
        <span class="muted">探测于 ${escapeHtml(formatTs(p.probed_at))}</span>
      </div>
    `;
  }

  const parts = [
    `<span class="badge badge-live">HTTP ${escapeHtml(p.http_status || 200)}</span>`,
    `<span>${tipHtml("TTFB", "TTFB")} ${escapeHtml(p.ttfb_ms)}ms</span>`,
  ];

  if (p.approx_delay_ms !== null && p.approx_delay_ms !== undefined) {
    const labelHtml =
      p.probe_kind === "ts"
        ? tipHtml("PDT延迟", "PDT_DELAY")
        : tipHtml("近似延迟", "APPROX_DELAY");
    parts.push(`<span>${labelHtml} <strong>${escapeHtml(formatMsAsSec(p.approx_delay_ms))}</strong></span>`);
  }

  if (p.relative_to_origin_ms !== null && p.relative_to_origin_ms !== undefined) {
    const rel = p.relative_to_origin_ms;
    const sign = rel >= 0 ? "+" : "";
    const cls = rel <= 200 ? "badge-origin" : "badge-degraded";
    const text = rel === 0 ? "真原画基准" : `相对真原画 ${sign}${formatMsAsSec(rel)}`;
    parts.push(
      `<span class="badge ${cls}" title="${escapeHtml(TERM_TIPS.REL_ORIGIN)}"><span class="term-tip">${escapeHtml(text)}</span></span>`
    );
  }

  if (p.playlist_buffer_ms) {
    parts.push(
      `<span class="muted">${tipHtml("列表缓冲", "PLAYLIST_BUF")} ${escapeHtml(formatMsAsSec(p.playlist_buffer_ms))}</span>`
    );
  }

  if (p.server_hint) {
    if (p.server_hint === "BSRS" && p.edge_pts_ms === null) {
      parts.push(
        `<span class="muted">${tipHtml("BSRS", "BSRS")} (首包${tipHtml("PTS", "PTS")}归零)</span>`
      );
    } else if (p.server_hint === "BSRS") {
      parts.push(`<span class="muted">${tipHtml("BSRS", "BSRS")}</span>`);
    } else if (p.server_hint === "TLSS") {
      parts.push(`<span class="muted">${tipHtml("TLSS", "TLSS")}</span>`);
    } else {
      parts.push(`<span class="muted">${escapeHtml(p.server_hint)}</span>`);
    }
  }

  parts.push(`<span class="muted">探测于 ${escapeHtml(formatTs(p.probed_at))}</span>`);
  return `<div class="probe-strip">${parts.join("")}</div>`;
}

async function probeCurrentSession() {
  if (!state.selectedSessionId || state.probingSession) return;
  state.probingSession = true;
  const btn = $("btnProbeSession");
  btn.disabled = true;
  btn.textContent = "探测中...";
  renderSessionDetail();

  try {
    const resp = await apiFetch(`/api/sessions/${state.selectedSessionId}/probe`);
    for (const item of resp.results || []) {
      state.probeResults.set(item.stream_id, item);
    }
    const okCount = (resp.results || []).filter((r) => r.ok).length;
    showToast(`探测完成：${okCount}/${(resp.results || []).length} 路流可用`);
  } catch (err) {
    if (err.message !== "Unauthorized") {
      showToast(`探测失败: ${err.message}`, true);
    }
  } finally {
    state.probingSession = false;
    btn.disabled = false;
    btn.textContent = "测试全部延迟";
    renderSessionDetail();
  }
}

async function probeSingleStream(streamId) {
  if (state.probingStreamIds.has(streamId)) return;
  state.probingStreamIds.add(streamId);
  renderSessionDetail();

  try {
    const item = await apiFetch(`/api/streams/${streamId}/probe`);
    state.probeResults.set(item.stream_id, item);
    showToast(item.ok ? `流 #${streamId} 可用 (TTFB ${item.ttfb_ms}ms)` : `流 #${streamId} 不可用 (${item.error || "失败"})`, !item.ok);
  } catch (err) {
    if (err.message !== "Unauthorized") {
      showToast(`探测失败: ${err.message}`, true);
    }
  } finally {
    state.probingStreamIds.delete(streamId);
    renderSessionDetail();
  }
}

// Room Events Tab
async function loadEvents() {
  const targetRoomId =
    state.selectedRoomId || (state.rooms[0] ? String(state.rooms[0].runtime.room_id) : "");

  if (!targetRoomId) {
    $("eventsList").innerHTML = '<div class="empty-state">暂无监控房间</div>';
    return;
  }

  const params = new URLSearchParams({
    limit: String(EVENTS_PAGE_SIZE),
    offset: String(state.eventsPage * EVENTS_PAGE_SIZE),
  });
  const rows = await apiFetch(`/api/rooms/${targetRoomId}/events?${params.toString()}`);
  state.events = rows;
  renderEvents(targetRoomId);
}

function renderEvents(roomId) {
  const list = $("eventsList");
  $("eventsPageInfo").textContent = `房间 #${roomId} · 第 ${state.eventsPage + 1} 页`;
  $("btnEventsPrev").disabled = state.eventsPage === 0;
  $("btnEventsNext").disabled = state.events.length < EVENTS_PAGE_SIZE;

  if (!state.events.length) {
    list.innerHTML = `<div class="empty-state">房间 #${escapeHtml(roomId)} 暂无长连接事件记录</div>`;
    return;
  }

  list.innerHTML = state.events
    .map((ev) => {
      let badgeCls = "badge-offline";
      if (ev.event_type === "LIVE") badgeCls = "badge-event-live";
      else if (ev.event_type === "PREPARING") badgeCls = "badge-event-preparing";
      else if (ev.event_type === "ROOM_CHANGE") badgeCls = "badge-event-change";

      const detailParts = [];
      if (ev.title) detailParts.push(`标题: ${ev.title}`);
      if (ev.area_name) detailParts.push(`分区: ${[ev.parent_area_name, ev.area_name].filter(Boolean).join("/")}`);
      if (ev.session_id) detailParts.push(`场次 #${ev.session_id}`);

      let prettyPayload = ev.payload_json;
      try {
        prettyPayload = JSON.stringify(JSON.parse(ev.payload_json), null, 2);
      } catch {
        // keep raw
      }

      return `
        <div class="event-card">
          <div class="event-row">
            <div class="event-left">
              <span class="badge ${badgeCls}">${escapeHtml(ev.event_type)}</span>
              <span>${escapeHtml(detailParts.join(" · ") || "状态变更")}</span>
            </div>
            <div class="event-left">
              <span class="muted mono">${escapeHtml(formatTs(ev.received_at))}</span>
              <button class="btn btn-sm btn-ghost btn-toggle-payload">JSON</button>
            </div>
          </div>
          <pre class="event-payload hidden">${escapeHtml(prettyPayload)}</pre>
        </div>
      `;
    })
    .join("");

  list.querySelectorAll(".btn-toggle-payload").forEach((btn) => {
    btn.addEventListener("click", () => {
      const pre = btn.closest(".event-card").querySelector(".event-payload");
      pre.classList.toggle("hidden");
    });
  });
}

// Raw Snapshots Modal
async function openSnapshotsModal() {
  if (!state.selectedSessionId) return;
  $("snapshotsModalTitle").textContent = `场次 #${state.selectedSessionId} 原始 JSON 快照`;
  $("snapshotsSidebar").innerHTML = '<div class="muted">加载中...</div>';
  $("snapshotJsonPre").textContent = "";
  $("btnCopySnapshot").disabled = true;
  $("snapshotsModal").classList.remove("hidden");

  try {
    const rows = await apiFetch(`/api/sessions/${state.selectedSessionId}/snapshots?include_payload=true`);
    state.snapshots = rows;
    state.selectedSnapshotIdx = 0;
    renderSnapshotsModal();
  } catch (err) {
    $("snapshotsSidebar").innerHTML = `<div class="room-error">${escapeHtml(err.message)}</div>`;
  }
}

function renderSnapshotsModal() {
  const sidebar = $("snapshotsSidebar");
  if (!state.snapshots.length) {
    sidebar.innerHTML = '<div class="muted">该场次未留存原始快照</div>';
    $("snapshotMeta").textContent = "无快照";
    $("snapshotJsonPre").textContent = "";
    $("btnCopySnapshot").disabled = true;
    return;
  }

  sidebar.innerHTML = state.snapshots
    .map(
      (snap, i) => `
      <div class="snapshot-item${i === state.selectedSnapshotIdx ? " active" : ""}" data-snap-idx="${i}">
        <div class="mono"><strong>${escapeHtml(snap.reason)}</strong></div>
        <div class="muted mono">${escapeHtml(formatTs(snap.captured_at))}</div>
      </div>
    `
    )
    .join("");

  sidebar.querySelectorAll(".snapshot-item").forEach((el) => {
    el.addEventListener("click", () => {
      state.selectedSnapshotIdx = Number(el.getAttribute("data-snap-idx"));
      renderSnapshotsModal();
    });
  });

  const cur = state.snapshots[state.selectedSnapshotIdx];
  $("snapshotMeta").textContent = `#${cur.id} · ${cur.reason} · ${formatTs(cur.captured_at)}`;
  let formatted = cur.payload_json || "";
  try {
    formatted = JSON.stringify(JSON.parse(formatted), null, 2);
  } catch {
    // keep raw
  }
  $("snapshotJsonPre").textContent = formatted;
  $("btnCopySnapshot").disabled = !formatted;
}

// Refresh Loop
async function refreshAll(autoSelect = false) {
  await loadHealth();
  try {
    await loadRooms();
    if (state.activeTab === "sessions") {
      await loadSessions(autoSelect);
    } else {
      await loadEvents();
    }
  } catch (err) {
    if (err.message !== "Unauthorized") {
      showToast(`刷新失败: ${err.message}`, true);
    }
  }
}

function startAutoRefresh() {
  stopAutoRefresh();
  if (!state.autoRefresh) return;
  state.refreshTimer = setInterval(() => {
    if (state.authModalOpen) return;
    if (!$("snapshotsModal").classList.contains("hidden")) return;
    refreshAll(false);
  }, REFRESH_INTERVAL_MS);
}

function stopAutoRefresh() {
  if (state.refreshTimer) {
    clearInterval(state.refreshTimer);
    state.refreshTimer = null;
  }
}

function bindEvents() {
  $("btnTheme").addEventListener("click", () => {
    const cur = document.documentElement.getAttribute("data-theme") || "dark";
    applyTheme(cur === "dark" ? "light" : "dark");
  });

  $("btnToggleRefresh").addEventListener("click", () => {
    state.autoRefresh = !state.autoRefresh;
    $("refreshIcon").textContent = state.autoRefresh ? "●" : "❚❚";
    $("refreshLabel").textContent = state.autoRefresh ? "自动 5s" : "已暂停";
    if (state.autoRefresh) {
      startAutoRefresh();
      refreshAll(false);
    } else {
      stopAutoRefresh();
    }
  });

  $("btnRefreshNow").addEventListener("click", () => refreshAll(false));

  // Token Modal
  $("btnToken").addEventListener("click", () => openTokenModal());
  $("btnCloseTokenModal").addEventListener("click", closeTokenModal);
  $("btnClearToken").addEventListener("click", () => {
    setToken("");
    closeTokenModal();
    showToast("已清除 API Token");
    refreshAll(false);
  });
  $("btnSaveToken").addEventListener("click", () => {
    setToken($("tokenInput").value.trim());
    closeTokenModal();
    showToast("API Token 已保存");
    refreshAll(true);
  });
  $("tokenInput").addEventListener("keydown", (e) => {
    if (e.key === "Enter") $("btnSaveToken").click();
  });

  // Tabs
  document.querySelectorAll(".tab").forEach((tab) => {
    tab.addEventListener("click", async () => {
      document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      tab.classList.add("active");
      const name = tab.getAttribute("data-tab");
      state.activeTab = name;
      $(`panel-${name}`).classList.add("active");
      if (name === "sessions") {
        await loadSessions(false);
      } else {
        await loadEvents();
      }
    });
  });

  // Room filter dropdown
  $("roomFilterSelect").addEventListener("change", async (e) => {
    state.selectedRoomId = e.target.value;
    state.sessionsPage = 0;
    state.eventsPage = 0;
    renderRooms();
    if (state.activeTab === "sessions") {
      await loadSessions(true);
    } else {
      await loadEvents();
    }
  });

  // Pagination
  $("btnSessionsPrev").addEventListener("click", async () => {
    if (state.sessionsPage > 0) {
      state.sessionsPage--;
      await loadSessions(false);
    }
  });
  $("btnSessionsNext").addEventListener("click", async () => {
    state.sessionsPage++;
    await loadSessions(false);
  });
  $("btnEventsPrev").addEventListener("click", async () => {
    if (state.eventsPage > 0) {
      state.eventsPage--;
      await loadEvents();
    }
  });
  $("btnEventsNext").addEventListener("click", async () => {
    state.eventsPage++;
    await loadEvents();
  });

  // Stream filters
  $("filterOriginOnly").addEventListener("change", (e) => {
    state.streamFilters.originOnly = e.target.checked;
    renderSessionDetail();
  });
  $("filterProtocol").addEventListener("change", (e) => {
    state.streamFilters.protocol = e.target.value;
    renderSessionDetail();
  });
  $("filterFormat").addEventListener("change", (e) => {
    state.streamFilters.format = e.target.value;
    renderSessionDetail();
  });
  $("filterCodec").addEventListener("change", (e) => {
    state.streamFilters.codec = e.target.value;
    renderSessionDetail();
  });

  // Snapshots modal & Probe button
  $("btnProbeSession").addEventListener("click", probeCurrentSession);
  $("btnOpenSnapshots").addEventListener("click", openSnapshotsModal);
  $("btnCloseSnapshotsModal").addEventListener("click", () => {
    $("snapshotsModal").classList.add("hidden");
  });
  $("btnCopySnapshot").addEventListener("click", () => {
    copyText($("snapshotJsonPre").textContent, "已复制原始 JSON");
  });
  $("snapshotsModal").addEventListener("click", (e) => {
    if (e.target === $("snapshotsModal")) {
      $("snapshotsModal").classList.add("hidden");
    }
  });
  $("tokenModal").addEventListener("click", (e) => {
    if (e.target === $("tokenModal")) {
      closeTokenModal();
    }
  });
}

// Init
initTheme();
bindEvents();
refreshAll(true);
startAutoRefresh();
