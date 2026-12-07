"use strict";

/* RocketMQ Dashboard frontend — vanilla JS, no dependencies. */

const state = {
  snapshot: null,
  topicFilter: "",
  activeTab: "brokers",
  msgLoaded: false,
  msgLoading: false,
  msgSeq: 0,
  // "browse" = pull-based browsing with 5s auto refresh; "id"/"key" =
  // one-shot exact lookups that must not be overwritten by auto refresh.
  msgExactMode: "browse",
  // Topic whose queue options are currently loaded into #msgQueue.
  msgQueueTopic: "",
  // Rolling window of per-snapshot throughput samples for the trend charts.
  trend: [],
};

const MSG_AUTO_REFRESH_MS = 5000;
// Rolling time window for the trend charts: retain the last hour of
// samples. Pruning is time-based so the span stays one hour even if
// ROCKETMQ_DASH_REFRESH is changed; TREND_MAX_POINTS is only a hard cap
// (720 = 1h at the default 5s refresh interval).
const TREND_WINDOW_MS = 60 * 60 * 1000;
const TREND_MAX_POINTS = 720;
// Upper bound of hover markers per chart; beyond this the markers are
// evenly thinned so a dense one-hour chart stays responsive and readable.
const TREND_DOT_LIMIT = 48;

const $ = (id) => document.getElementById(id);

/* ---------------- DOM helpers ---------------- */

function h(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") node.className = v;
    else if (k === "text") node.textContent = v;
    else if (k === "innerHTML") node.innerHTML = v;
    else if (k.startsWith("on") && typeof v === "function") {
      node.addEventListener(k.slice(2).toLowerCase(), v);
    } else if (k === "disabled" && v) {
      node.setAttribute(k, "");
    } else if (v !== false && v != null) {
      node.setAttribute(k, v);
    }
  }
  for (const child of [].concat(children)) {
    if (child == null) continue;
    node.appendChild(typeof child === "string" ? document.createTextNode(child) : child);
  }
  return node;
}

const fmtNum = (n) => Number(n || 0).toLocaleString("zh-CN");

function fmtTime(iso) {
  if (!iso) return "--:--:--";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "--:--:--";
  return d.toLocaleTimeString("zh-CN", { hour12: false });
}

// Hour-scale axis labels drop seconds (HH:MM), matching the one-hour window.
function fmtHourMin(iso) {
  if (!iso) return "--:--";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "--:--";
  return d.toLocaleTimeString("zh-CN", { hour12: false, hour: "2-digit", minute: "2-digit" });
}

// RocketMQ message timestamps are epoch milliseconds.
function fmtTimeMs(ms) {
  if (!ms) return "--";
  const d = new Date(Number(ms));
  if (Number.isNaN(d.getTime())) return "--";
  return d.toLocaleString("zh-CN", { hour12: false });
}

/* ---------------- toast ---------------- */

function toast(message, type = "info") {
  const el = h("div", { class: `toast toast-${type}` }, [
    h("span", { text: message }),
  ]);
  $("toastHost").appendChild(el);
  setTimeout(() => {
    el.classList.add("leaving");
    setTimeout(() => el.remove(), 260);
  }, 3200);
}

/* ---------------- api ---------------- */

async function api(url, options) {
  const res = await fetch(url, options);
  let data = {};
  try {
    data = await res.json();
  } catch (_) {
    /* non-JSON error body */
  }
  if (!res.ok) throw new Error(data.error || `请求失败 (HTTP ${res.status})`);
  return data;
}

async function refreshSnapshot() {
  try {
    state.snapshot = await api("/api/snapshot");
    renderAll();
  } catch (err) {
    toast(err.message, "error");
  }
}

/* ---------------- SSE ---------------- */

function setConn(kind, text) {
  const badge = $("connBadge");
  badge.className = `badge badge-conn state-${kind}`;
  $("connText").textContent = text;
}

function connectStream() {
  const es = new EventSource("/api/events");
  es.onopen = () => setConn("online", "实时连接");
  es.onmessage = (ev) => {
    try {
      state.snapshot = JSON.parse(ev.data);
      renderAll();
    } catch (err) {
      console.error("bad snapshot payload", err);
    }
  };
  es.onerror = () => setConn("connecting", "重连中…");
  // EventSource reconnects automatically; nothing else to do.
}

/* ---------------- header & stats ---------------- */

function renderHeader(snap) {
  const modeBadge = $("modeBadge");
  modeBadge.textContent = "实时集群";
  modeBadge.className = "badge badge-mode";
  $("nsAddr").textContent = `NameServer: ${(snap.nameServers || []).join(", ") || "-"}`;
  $("updatedAt").textContent = `更新于 ${fmtTime(snap.generatedAt)}`;
}

// Surface collection failures as a dismissible-free banner (no alert). The
// snapshot itself carries empty lists, so tables/charts render empty states.
function renderDataError(snap) {
  const banner = $("dataError");
  if (snap.error) {
    $("dataErrorMsg").textContent = snap.error;
    banner.classList.remove("hidden");
  } else {
    banner.classList.add("hidden");
  }
}

function statCard(label, iconSVG, value, hint) {
  return h("div", { class: "stat-card card" }, [
    h("div", { class: "stat-label" }, [
      h("span", { class: "stat-icon", innerHTML: iconSVG }),
      label,
    ]),
    h("div", { class: "stat-value", text: fmtNum(value) }),
    h("div", { class: "stat-hint", text: hint }),
  ]);
}

const ICONS = {
  cluster: `<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>`,
  broker: `<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="2" y="3" width="20" height="6" rx="2"/><rect x="2" y="15" width="20" height="6" rx="2"/><path d="M6 6h.01M6 18h.01"/></svg>`,
  topic: `<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M4 9h16M4 15h16M10 3 8 21M16 3l-2 18"/></svg>`,
  group: `<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M23 21v-2a4 4 0 0 0-3-3.87M16 3.13a4 4 0 0 1 0 7.75"/></svg>`,
};

function renderStats(snap) {
  const s = snap.stats;
  const cards = [
    statCard("集群数量", ICONS.cluster, s.clusterCount, "RocketMQ Cluster"),
    statCard("Broker 节点", ICONS.broker, s.brokerCount, `${s.masterCount} 个 Master 节点`),
    statCard("Topic 总数", ICONS.topic, s.topicCount, "含系统内部 Topic"),
    statCard("消费组数量", ICONS.group, s.groupCount, "订阅组配置总数"),
  ];
  const grid = $("statsGrid");
  grid.replaceChildren(...cards);
}

/* ---------------- trend charts (dependency-free inline SVG) ---------------- */

const SVG_NS = "http://www.w3.org/2000/svg";
const CHART_HEIGHT = 232;
const BROKER_LINE_COLORS = ["#7c93b8", "#a36fd1", "#14b8a6", "#f59e0b", "#ef6a6a", "#5aa9e6"];

function svgEl(tag, attrs = {}, children = []) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "text") {
      node.textContent = v;
      continue;
    }
    if (v === false || v == null) continue;
    node.setAttribute(k, v);
  }
  for (const child of [].concat(children)) {
    if (child != null) node.appendChild(child);
  }
  return node;
}

function toFiniteNum(v) {
  const n = parseFloat(v);
  return Number.isFinite(n) ? n : 0;
}

// Compact axis labels: 1.2k / 3.4万 / 1.2亿; trailing ".0" is trimmed so
// wide counters (e.g. 2500万) never overflow the left margin.
function compactNum(v) {
  const trim = (s) => s.replace(/\.0(?=[k万亿]|$)/, "");
  const a = Math.abs(v);
  if (a >= 1e8) return trim(`${(v / 1e8).toFixed(1)}亿`);
  if (a >= 1e4) return trim(`${(v / 1e4).toFixed(1)}万`);
  if (a >= 1e3) return trim(`${(v / 1e3).toFixed(1)}k`);
  return String(Math.round(v * 10) / 10);
}

// Round up to 1 / 2 / 2.5 / 5 × 10^n so grid lines land on tidy values.
function niceCeil(v) {
  if (v <= 0) return 1;
  const exp = Math.floor(Math.log10(v));
  const base = 10 ** exp;
  const f = v / base;
  const nf = f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10;
  return nf * base;
}

// Append one sample per snapshot; identical generatedAt replaces the last
// point so a duplicated SSE/REST payload never double-records.
function recordTrend(snap) {
  // Never fold failed/empty collections into the trend as zero points.
  if (snap.error) return;
  const brokers = (snap.brokers || [])
    .filter((b) => b.master)
    .map((b) => ({
      name: b.name,
      put: toFiniteNum(b.putTps),
      get: toFiniteNum(b.getTps),
      cum: toFiniteNum((b.runtime || {}).putMessageTimesTotal),
    }))
    .sort((a, b) => a.name.localeCompare(b.name));
  const point = {
    t: snap.generatedAt,
    putTotal: brokers.reduce((s, b) => s + b.put, 0),
    getTotal: brokers.reduce((s, b) => s + b.get, 0),
    cumTotal: brokers.reduce((s, b) => s + b.cum, 0),
    brokers,
  };
  const last = state.trend[state.trend.length - 1];
  if (last && last.t === point.t) {
    state.trend[state.trend.length - 1] = point;
  } else {
    state.trend.push(point);
    // Drop samples older than the one-hour window, then apply the hard cap.
    const cutoff = Date.parse(point.t) - TREND_WINDOW_MS;
    while (state.trend.length > 2 && Date.parse(state.trend[0].t) < cutoff) {
      state.trend.shift();
    }
    if (state.trend.length > TREND_MAX_POINTS) {
      state.trend.splice(0, state.trend.length - TREND_MAX_POINTS);
    }
  }
}

function legendChip(color, name, value, unit) {
  return h("span", { class: "chart-legend-item" }, [
    h("i", { class: "chart-legend-dot", style: `background:${color}` }),
    h("span", { class: "chart-legend-name", text: name }),
    h("b", { class: "mono", text: `${value}${unit ? " " + unit : ""}` }),
  ]);
}

// Build one SVG line chart. cfg: { title, unit, totalLabel, totalColor,
// totalKey, brokerMetric, integer }
function renderLineChart(el, cfg) {
  const pts = state.trend;
  const n = pts.length;
  const latest = n ? pts[n - 1] : null;
  const totalValue = latest ? latest[cfg.totalKey] : 0;

  const head = h("div", { class: "chart-head" }, [
    h("div", { class: "chart-title", text: cfg.title }),
    h("div", { class: "chart-current" }, [
      h("b", { class: "mono", text: cfg.integer ? fmtNum(totalValue) : totalValue.toFixed(1) }),
      h("span", { class: "chart-unit", text: cfg.unit }),
    ]),
  ]);

  const brokerNames = [...new Set(pts.flatMap((p) => p.brokers.map((b) => b.name)))];
  const legend = h("div", { class: "chart-legend" }, [
    legendChip(cfg.totalColor, cfg.totalLabel,
      cfg.integer ? fmtNum(totalValue) : totalValue.toFixed(1), cfg.integer ? "" : cfg.unit),
    ...brokerNames.map((name, i) => {
      const b = latest?.brokers.find((x) => x.name === name);
      const v = b ? b[cfg.brokerMetric] : 0;
      return legendChip(BROKER_LINE_COLORS[i % BROKER_LINE_COLORS.length], name,
        cfg.integer ? fmtNum(v) : v.toFixed(1), cfg.integer ? "" : cfg.unit);
    }),
  ]);

  if (n < 2) {
    el.replaceChildren(head, legend,
      h("div", { class: "chart-empty" }, [h("span", { class: "spinner" }), "趋势采集中，保留最近 1 小时数据，随快照逐步累积…"]));
    return;
  }

  const width = Math.max(el.clientWidth || 0, 280);
  const height = CHART_HEIGHT;
  const padL = 56, padR = 14, padT = 12, padB = 26;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;

  const series = [
    { name: cfg.totalLabel, color: cfg.totalColor, values: pts.map((p) => p[cfg.totalKey]), width: 2.4, area: true },
    ...brokerNames.map((bn, i) => ({
      name: bn,
      color: BROKER_LINE_COLORS[i % BROKER_LINE_COLORS.length],
      values: pts.map((p) => (p.brokers.find((b) => b.name === bn) || {})[cfg.brokerMetric] || 0),
      width: 1.4,
      area: false,
    })),
  ];
  const yMax = niceCeil(Math.max(1, ...series.flatMap((s) => s.values)));
  const xAt = (i) => padL + (n === 1 ? plotW : (plotW * i) / (n - 1));
  const yAt = (v) => padT + plotH * (1 - v / yMax);

  const svg = svgEl("svg", { viewBox: `0 0 ${width} ${height}`, width, height, role: "img" });
  const gradId = `${el.id}-grad`;
  const defs = svgEl("defs", {},
    svgEl("linearGradient", { id: gradId, x1: 0, y1: 0, x2: 0, y2: 1 }, [
      svgEl("stop", { offset: "0%", "stop-color": cfg.totalColor, "stop-opacity": 0.22 }),
      svgEl("stop", { offset: "100%", "stop-color": cfg.totalColor, "stop-opacity": 0.02 }),
    ]));
  svg.appendChild(defs);

  // Horizontal grid + y labels (5 lines, 4 segments).
  for (let k = 0; k <= 4; k++) {
    const y = padT + (plotH * k) / 4;
    const val = yMax * (4 - k) / 4;
    svg.appendChild(svgEl("line", { x1: padL, y1: y, x2: width - padR, y2: y, class: "chart-grid-line" }));
    svg.appendChild(svgEl("text", { x: padL - 8, y: y + 4, class: "chart-axis-text", "text-anchor": "end", text: compactNum(val) }));
  }

  // X time labels: at most 5 evenly spaced samples, fewer on narrow cards.
  // Once the window spans 30+ minutes, labels drop seconds (HH:MM).
  const spanMs = n > 1 ? Date.parse(pts[n - 1].t) - Date.parse(pts[0].t) : 0;
  const axisFmt = spanMs >= 30 * 60 * 1000 ? fmtHourMin : fmtTime;
  const maxLabels = Math.max(2, Math.floor(plotW / 76) + 1);
  const labelCount = Math.min(5, n, maxLabels);
  for (let k = 0; k < labelCount; k++) {
    const idx = Math.round((k * (n - 1)) / Math.max(1, labelCount - 1));
    svg.appendChild(svgEl("text", {
      x: xAt(idx), y: height - 8, class: "chart-axis-text",
      "text-anchor": k === 0 ? "start" : k === labelCount - 1 ? "end" : "middle",
      text: axisFmt(pts[idx].t),
    }));
  }

  for (const s of series) {
    const d = s.values.map((v, i) => `${i === 0 ? "M" : "L"}${xAt(i).toFixed(1)},${yAt(v).toFixed(1)}`).join("");
    if (s.area) {
      const area = `${d} L${xAt(n - 1).toFixed(1)},${(padT + plotH).toFixed(1)} L${xAt(0).toFixed(1)},${(padT + plotH).toFixed(1)} Z`;
      svg.appendChild(svgEl("path", { d: area, fill: `url(#${gradId})`, stroke: "none" }));
    }
    svg.appendChild(svgEl("path", { d, fill: "none", stroke: s.color, "stroke-width": s.width, "stroke-linejoin": "round", "stroke-linecap": "round" }));
    // Hover dots on the total line only. On the one-hour window a full dot
    // per sample (up to 720) would overlap and balloon the SVG node count,
    // so thin them to at most TREND_DOT_LIMIT evenly spaced markers while
    // always keeping the latest point.
    if (s.area) {
      const dotStride = Math.max(1, Math.ceil(n / TREND_DOT_LIMIT));
      s.values.forEach((v, i) => {
        if (i % dotStride !== 0 && i !== n - 1) return;
        const c = svgEl("circle", { cx: xAt(i), cy: yAt(v), r: 2.6, fill: "#fff", stroke: s.color, "stroke-width": 1.6 });
        c.appendChild(svgEl("title", { text: `${fmtTime(pts[i].t)} ${s.name}：${cfg.integer ? fmtNum(v) : v.toFixed(1)}${cfg.integer ? "" : " " + cfg.unit}` }));
        svg.appendChild(c);
      });
    }
  }
  el.replaceChildren(head, legend, svg);
}

function renderTrendCharts() {
  renderLineChart($("chartPut"), {
    title: "消息生产 TPS 趋势",
    unit: "msg/s",
    totalLabel: "集群生产总量",
    totalColor: "#2563eb",
    totalKey: "putTotal",
    brokerMetric: "put",
    integer: false,
  });
  renderLineChart($("chartGet"), {
    title: "消息消费 TPS 趋势",
    unit: "msg/s",
    totalLabel: "集群消费总量",
    totalColor: "#15945b",
    totalKey: "getTotal",
    brokerMetric: "get",
    integer: false,
  });
  renderLineChart($("chartCum"), {
    title: "累计生产消息数趋势",
    unit: "条",
    totalLabel: "集群累计生产",
    totalColor: "#c2710c",
    totalKey: "cumTotal",
    brokerMetric: "cum",
    integer: true,
  });
}

/* ---------------- tables ---------------- */

function renderBrokers(snap) {
  const rows = snap.brokers.map((b) =>
    h("tr", {}, [
      h("td", { text: b.name }),
      h("td", { class: "muted", text: b.cluster }),
      h("td", { class: "mono", text: b.address }),
      h("td", {}, h("span", { class: `pill ${b.master ? "pill-master" : "pill-slave"}`, text: b.master ? "Master" : "Slave" })),
      h("td", { class: "muted", text: b.version || "-" }),
      h("td", { class: "mono", text: b.putTps ? `${b.putTps} msg/s` : "-" }),
      h("td", {}, h("span", {
        class: `pill ${b.status === "online" ? "pill-status-online" : "pill-status-error"}`,
        text: b.status === "online" ? "在线" : "异常",
      })),
    ])
  );
  $("brokerTbody").replaceChildren(...(rows.length ? rows : [emptyRow(7, "暂无 Broker 数据")]));
}

function renderTopics(snap) {
  const keyword = state.topicFilter.trim().toLowerCase();
  const list = snap.topics.filter((t) => !keyword || t.name.toLowerCase().includes(keyword));
  const rows = list.map((t) =>
    h("tr", {}, [
      h("td", { class: "mono", text: t.name }),
      h("td", {}, h("span", { class: `pill ${t.system ? "pill-system" : "pill-user"}`, text: t.system ? "系统" : "用户" })),
      h("td", { class: "muted", text: (t.brokerNames || []).join(" / ") || "-" }),
      h("td", { class: "cell-actions" }, [
        h("button", { class: "btn btn-sm btn-ghost", onclick: () => openTopicRoute(t.name), text: "路由" }),
        h("button", { class: "btn btn-sm btn-danger", onclick: () => confirmDeleteTopic(t.name), text: "删除" }),
      ]),
    ])
  );
  $("topicTbody").replaceChildren(...(rows.length ? rows : [emptyRow(4, keyword ? "没有匹配的 Topic" : "暂无 Topic 数据")]));
}

function renderGroups(snap) {
  const rows = snap.groups.map((g) =>
    h("tr", {}, [
      h("td", { class: "mono", text: g.name }),
      h("td", {}, h("span", { class: `pill ${g.consumeEnable ? "pill-on" : "pill-off"}`, text: g.consumeEnable ? "启用" : "停用" })),
      h("td", { class: "muted", text: String(g.retryMaxTimes) }),
      h("td", { class: "muted", text: g.broker || "-" }),
      h("td", { class: "cell-actions" },
        h("button", { class: "btn btn-sm btn-ghost", onclick: () => openGroupProgress(g.name), text: "消费进度" })),
    ])
  );
  $("groupTbody").replaceChildren(...(rows.length ? rows : [emptyRow(5, "暂无消费组数据")]));
}

function emptyRow(cols, text) {
  return h("tr", {}, h("td", { colspan: cols, class: "empty-state", text }));
}

/* ---------------- modal ---------------- */

// Timer for the group-progress modal's silent self-refresh; cleared when
// the modal closes so no polling outlives the dialog.
let progressTimer = null;
let progressRefreshing = false;

function stopProgressRefresh() {
  if (progressTimer) {
    clearInterval(progressTimer);
    progressTimer = null;
  }
  progressRefreshing = false;
}

function openModal(title, contentNode) {
  $("modalTitle").textContent = title;
  $("modalBody").replaceChildren(contentNode);
  $("modalMask").classList.remove("hidden");
}

function closeModal() {
  stopProgressRefresh();
  $("modalMask").classList.add("hidden");
  $("modalBody").replaceChildren();
}

function loadingNode() {
  return h("div", { class: "loading" }, [h("span", { class: "spinner" }), "加载中…"]);
}

async function openTopicRoute(topic) {
  const body = h("div", {}, loadingNode());
  openModal(`Topic 路由 · ${topic}`, body);
  try {
    const route = await api(`/api/topics/${encodeURIComponent(topic)}/route`);
    const rows = route.queues.map((q) =>
      h("tr", {}, [
        h("td", { text: q.brokerName }),
        h("td", { class: "mono", text: String(q.readQueueNums) }),
        h("td", { class: "mono", text: String(q.writeQueueNums) }),
        h("td", { class: "mono", text: String(q.perm) }),
      ])
    );
    body.replaceChildren(
      h("div", { class: "detail-title", text: "队列分配（每个 Broker 的读写队列数）" }),
      h("div", { class: "table-scroll" },
        h("table", {}, [
          h("thead", {}, h("tr", {}, [
            h("th", { text: "Broker" }), h("th", { text: "读队列" }), h("th", { text: "写队列" }), h("th", { text: "权限" }),
          ])),
          h("tbody", {}, rows.length ? rows : emptyRow(4, "无路由数据")),
        ]))
    );
  } catch (err) {
    body.replaceChildren(h("div", { class: "empty-state", text: err.message }));
  }
}

function groupProgressNode(p) {
  const diffClass = p.totalDiff > 10000 ? "danger" : p.totalDiff > 1000 ? "warn" : "ok";
  const rows = p.queues.map((q) =>
    h("tr", {}, [
      h("td", { class: "mono", text: q.topic }),
      h("td", { text: q.brokerName }),
      h("td", { class: "mono", text: `Q${q.queueId}` }),
      h("td", { class: "mono", text: fmtNum(q.minOffset) }),
      h("td", { class: "mono", text: fmtNum(q.maxOffset) }),
      h("td", { class: "mono", text: q.consumerOffset < 0 ? "无提交" : fmtNum(q.consumerOffset) }),
      h("td", { class: "mono", text: fmtNum(q.diff) }),
    ])
  );
  return h("div", {}, [
    h("div", { class: "summary-grid" }, [
      summaryItem("在线状态", p.online ? "在线" : "离线", p.online ? "ok" : "warn"),
      summaryItem("客户端数", String(p.clientCount)),
      summaryItem("队列数", String(p.queues.length)),
      summaryItem("总堆积量", fmtNum(p.totalDiff), diffClass),
    ]),
    h("div", { class: "detail-title" }, [
      h("span", { text: "队列偏移量明细" }),
      h("span", { class: "modal-live-hint", text: `每 ${MSG_AUTO_REFRESH_MS / 1000} 秒自动刷新 · 更新于 ${fmtTime(new Date().toISOString())}` }),
    ]),
    h("div", { class: "table-scroll" },
      h("table", {}, [
        h("thead", {}, h("tr", {}, [
          h("th", { text: "Topic" }), h("th", { text: "Broker" }), h("th", { text: "队列" }),
          h("th", { text: "Min Offset" }), h("th", { text: "Max Offset" }),
          h("th", { text: "消费 Offset" }), h("th", { text: "堆积" }),
        ])),
        h("tbody", {}, rows.length ? rows : emptyRow(7, "该消费组当前无在线订阅")),
      ]))
  ]);
}

async function openGroupProgress(group) {
  stopProgressRefresh();
  const body = h("div", {}, loadingNode());
  openModal(`消费进度 · ${group}`, body);

  const load = async ({ silent = false } = {}) => {
    if (progressRefreshing) return;
    progressRefreshing = true;
    try {
      const p = await api(`/api/groups/${encodeURIComponent(group)}/progress`);
      // The dialog may have been closed (or swapped) while the request
      // was in flight; never touch a stale modal body.
      if ($("modalMask").classList.contains("hidden")) return;
      body.replaceChildren(groupProgressNode(p));
    } catch (err) {
      if (!silent) body.replaceChildren(h("div", { class: "empty-state", text: err.message }));
    } finally {
      progressRefreshing = false;
    }
  };

  await load();
  progressTimer = setInterval(() => {
    if ($("modalMask").classList.contains("hidden")) {
      stopProgressRefresh();
      return;
    }
    load({ silent: true });
  }, MSG_AUTO_REFRESH_MS);
}

function summaryItem(label, value, tone) {
  return h("div", { class: "summary-item" }, [
    h("div", { class: "k", text: label }),
    h("div", { class: `v ${tone || ""}`, text: value }),
  ]);
}

function openCreateTopic() {
  const masters = (state.snapshot?.brokers || []).filter((b) => b.master);
  const brokerOptions = [...new Set(masters.map((b) => b.name))];

  const nameInput = h("input", { type: "text", placeholder: "例如 ORDER_TOPIC", maxlength: "128" });
  const queueInput = h("input", { type: "number", value: "8", min: "1", max: "255" });
  const brokerSelect = h("select", {},
    brokerOptions.length
      ? brokerOptions.map((n) => h("option", { value: n, text: n }))
      : [h("option", { value: "", text: "默认 Broker" })]);

  const body = h("div", {}, [
    h("div", { class: "form-field" }, [
      h("label", { text: "Topic 名称" }),
      nameInput,
      h("div", { class: "form-hint", text: "建议使用大写字母与下划线，创建后将同步到 NameServer" }),
    ]),
    h("div", { class: "form-field" }, [
      h("label", { text: "队列数量（读/写一致）" }),
      queueInput,
    ]),
    h("div", { class: "form-field" }, [
      h("label", { text: "目标 Broker（Master）" }),
      brokerSelect,
    ]),
    h("div", { class: "form-actions" }, [
      h("button", { class: "btn", onclick: closeModal, text: "取消" }),
      h("button", {
        class: "btn btn-primary",
        text: "确认创建",
        onclick: async () => {
          const topic = nameInput.value.trim();
          if (!topic) {
            toast("请输入 Topic 名称", "error");
            nameInput.focus();
            return;
          }
          const queueNums = parseInt(queueInput.value, 10);
          if (!Number.isFinite(queueNums) || queueNums < 1) {
            toast("队列数量必须为正整数", "error");
            return;
          }
          try {
            await api("/api/topics", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ topic, queueNums, brokerName: brokerSelect.value }),
            });
            toast(`Topic ${topic} 创建成功`, "success");
            closeModal();
            setTimeout(refreshSnapshot, 400);
          } catch (err) {
            toast(err.message, "error");
          }
        },
      }),
    ]),
  ]);
  openModal("新建 Topic", body);
  setTimeout(() => nameInput.focus(), 60);
}

function openSendMessage() {
  // System topics (%RETRY%*, SCHEDULE_TOPIC_XXXX, etc.) must not receive
  // user-produced messages; the broker gives them special handling.
  const topics = (state.snapshot?.topics || [])
    .filter((t) => !t.system)
    .map((t) => t.name);
  const topicSelect = h("select", {},
    topics.length
      ? topics.map((n) => h("option", { value: n, text: n }))
      : [h("option", { value: "", text: "暂无可选 Topic" })]);
  if (topics.includes($("msgTopic").value)) topicSelect.value = $("msgTopic").value;

  const tagInput = h("input", { type: "text", placeholder: "可选，例如 LOGIN-TAG", maxlength: "128" });
  const keysInput = h("input", { type: "text", placeholder: "可选，多个 Key 用空格分隔", maxlength: "512" });
  const bodyInput = h("textarea", { placeholder: "必填，消息体内容（支持 JSON 或纯文本）", maxlength: "1000000" });
  const sendBtn = h("button", { class: "btn btn-primary", text: "发送" });

  const body = h("div", {}, [
    h("div", { class: "form-field" }, [
      h("label", { text: "Topic" }),
      topicSelect,
      h("div", { class: "form-hint", text: "消息将随机写入该 Topic 的一个可写队列" }),
    ]),
    h("div", { class: "form-field" }, [
      h("label", { text: "Tag（标签）" }),
      tagInput,
    ]),
    h("div", { class: "form-field" }, [
      h("label", { text: "Keys（业务 Key）" }),
      keysInput,
      h("div", { class: "form-hint", text: "用于按 Key 检索消息，多个 Key 以空格分隔" }),
    ]),
    h("div", { class: "form-field" }, [
      h("label", { text: "消息体 Body" }),
      bodyInput,
      h("div", { class: "form-hint", text: "按 UTF-8 原文发送，单条最大 4 MiB" }),
    ]),
    h("div", { class: "form-actions" }, [
      h("button", { class: "btn", onclick: closeModal, text: "取消" }),
      sendBtn,
    ]),
  ]);

  sendBtn.addEventListener("click", async () => {
    const topic = topicSelect.value;
    const payload = bodyInput.value;
    if (!topic) {
      toast("请选择 Topic", "error");
      return;
    }
    if (!payload.trim()) {
      toast("消息体不能为空", "error");
      bodyInput.focus();
      return;
    }
    sendBtn.disabled = true;
    try {
      const res = await api("/api/messages/send", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          topic,
          tag: tagInput.value.trim(),
          keys: keysInput.value.trim(),
          body: payload,
        }),
      });
      toast(`发送成功：已写入 Q${res.queueId}，Queue Offset ${res.queueOffset}`, "success");
      closeModal();
      if (state.activeTab === "messages" && $("msgTopic").value === topic) {
        setTimeout(() => loadMessages({ silent: true }), 500);
      }
    } catch (err) {
      toast(err.message, "error");
    } finally {
      sendBtn.disabled = false;
    }
  });

  openModal("发送消息", body);
  setTimeout(() => bodyInput.focus(), 60);
}

function confirmDeleteTopic(topic) {
  const body = h("div", {}, [
    h("p", { style: "color:var(--text-secondary);font-size:13.5px;line-height:1.7" }, [
      "确定要从 NameServer 删除 Topic ",
      h("span", { class: "mono", style: "color:var(--danger)", text: topic }),
      " 的路由吗？此操作不可恢复，Broker 上的历史消息不会立即清理。",
    ]),
    h("div", { class: "form-actions" }, [
      h("button", { class: "btn", onclick: closeModal, text: "取消" }),
      h("button", {
        class: "btn btn-danger",
        text: "确认删除",
        onclick: async () => {
          try {
            await api(`/api/topics/${encodeURIComponent(topic)}`, { method: "DELETE" });
            toast(`Topic ${topic} 已删除`, "success");
            closeModal();
            setTimeout(refreshSnapshot, 400);
          } catch (err) {
            toast(err.message, "error");
          }
        },
      }),
    ]),
  ]);
  openModal("删除确认", body);
}

/* ---------------- message browser ---------------- */

// Fill a select while preserving the current selection.
function syncSelect(selectEl, values, placeholder) {
  const previous = selectEl.value;
  const options = values.map((v) => h("option", { value: v, text: v }));
  if (placeholder) options.unshift(h("option", { value: "", text: placeholder }));
  selectEl.replaceChildren(...options);
  if (values.includes(previous)) selectEl.value = previous;
}

// Keep the message filter selects in sync with every SSE snapshot without
// resetting the user's current choice.
function syncMessageFilters(snap) {
  const topics = (snap.topics || []).map((t) => t.name);
  const groups = (snap.groups || []).map((g) => g.name);
  syncSelect($("msgTopic"), topics);
  syncSelect($("msgGroup"), groups);
  syncSelect($("msgExactTopic"), topics);
  // Rebuild the queue dropdown only when the selected topic changes; routes
  // are fetched on demand and cached, so SSE snapshots cause no extra RPCs.
  if ($("msgTopic").value !== state.msgQueueTopic) {
    syncMessageQueueOptions($("msgTopic").value);
  }
}

// Route cache: topic -> read queue count. A missing/zero count means the
// dropdown falls back to "全部队列", which the backend always accepts.
const msgRouteQueueCache = new Map();
const msgRouteInflight = new Map();

function fetchMessageQueueNums(topic) {
  if (msgRouteQueueCache.has(topic)) return Promise.resolve(msgRouteQueueCache.get(topic));
  if (msgRouteInflight.has(topic)) return msgRouteInflight.get(topic);
  const pending = api(`/api/topics/${encodeURIComponent(topic)}/route`)
    .then((route) => {
      // Queue ids are per broker and uniform across brokers; mirror the
      // backend, which browses the first master broker's read queues.
      const nums = route.queues?.length ? route.queues[0].readQueueNums : 0;
      msgRouteQueueCache.set(topic, nums);
      return nums;
    })
    .catch(() => 0)
    .finally(() => msgRouteInflight.delete(topic));
  msgRouteInflight.set(topic, pending);
  return pending;
}

// Rebuild #msgQueue with exactly the queues the selected topic owns, so an
// out-of-range queueId (broker code=1 "queueId is illegal") can never be
// selected from the UI.
async function syncMessageQueueOptions(topic) {
  state.msgQueueTopic = topic;
  const select = $("msgQueue");
  if (!topic) {
    select.replaceChildren(h("option", { value: "-1", text: "全部队列" }));
    return;
  }
  const nums = await fetchMessageQueueNums(topic);
  // A newer topic switch supersedes this response.
  if (state.msgQueueTopic !== topic) return;
  const previous = select.value;
  const options = [h("option", { value: "-1", text: "全部队列" })];
  for (let i = 0; i < nums; i += 1) {
    options.push(h("option", { value: String(i), text: `Q${i}` }));
  }
  select.replaceChildren(...options);
  select.value = options.some((o) => o.value === previous) ? previous : "-1";
}

function currentMessageQuery() {
  const params = new URLSearchParams({
    topic: $("msgTopic").value,
    group: $("msgGroup").value,
    queueId: $("msgQueue").value,
    position: $("msgPosition").value,
    limit: $("msgLimit").value,
  });
  return `/api/messages?${params.toString()}`;
}

async function loadMessages({ silent = false } = {}) {
  const topic = $("msgTopic").value;
  if (!topic) {
    $("msgMeta").textContent = "当前没有可选 Topic";
    return;
  }
  // Any browse query (manual or auto) leaves exact-lookup mode.
  state.msgExactMode = "browse";
  const seq = ++state.msgSeq;
  state.msgLoading = true;
  if (!silent) {
    $("msgQueryBtn").disabled = true;
    $("msgTbody").replaceChildren(h("tr", {}, h("td", { colspan: 8, class: "empty-state" },
      h("span", { class: "spinner" }))));
  }
  try {
    const page = await api(currentMessageQuery());
    if (seq !== state.msgSeq) return; // a newer query superseded this one
    state.msgLoaded = true;
    renderMessages(page);
  } catch (err) {
    if (seq !== state.msgSeq) return;
    $("msgMeta").textContent = "";
    $("msgTbody").replaceChildren(h("tr", {}, h("td", { colspan: 8, class: "empty-state", text: err.message })));
    if (!silent) toast(err.message, "error");
  } finally {
    if (seq === state.msgSeq) {
      state.msgLoading = false;
      $("msgQueryBtn").disabled = false;
    }
  }
}

function consumeBadge(status) {
  const map = {
    consumed: ["msg-status-consumed", "已消费"],
    pending: ["msg-status-pending", "未消费"],
    unknown: ["msg-status-unknown", "未知"],
  };
  const [cls, text] = map[status] || map.unknown;
  return h("span", { class: `msg-status ${cls}`, text: text });
}

function renderMessages(page) {
  const consumed = page.messages.filter((m) => m.consumeStatus === "consumed").length;
  const pending = page.messages.filter((m) => m.consumeStatus === "pending").length;
  const meta = [];
  if (page.exactLabel) {
    meta.push(h("span", { class: "exact-tag", text: page.exactLabel }));
  }
  meta.push(h("span", {}, [h("b", { text: "Topic：" }), page.topic]));
  if (!page.exact) {
    meta.push(h("span", {}, [h("b", { text: "消费组：" }), page.group || "未选择"]));
  }
  meta.push(h("span", {}, [h("b", { text: "本页消息：" }), `${page.messages.length} 条`]));
  if (!page.exact) {
    meta.push(h("span", {}, [h("b", { text: "已消费：" }), `${consumed} 条`]));
    meta.push(h("span", {}, [h("b", { text: "未消费：" }), `${pending} 条`]));
  }
  meta.push(h("span", { text: page.note || "" }));
  $("msgMeta").replaceChildren(...meta);

  const rows = page.messages.map((m) =>
    h("tr", {}, [
      h("td", {}, consumeBadge(m.consumeStatus)),
      h("td", { class: "mono", text: `Q${m.queueId}` }),
      h("td", { class: "mono", text: fmtNum(m.queueOffset) }),
      h("td", {}, m.tag ? h("span", { class: "pill pill-master", text: m.tag }) : h("span", { class: "muted", text: "-" })),
      h("td", { class: "mono", text: m.keys || "-" }),
      h("td", {}, h("div", { class: "msg-body-preview", title: m.body, text: m.body || "-" })),
      h("td", { class: "muted", text: fmtTimeMs(m.bornTime) }),
      h("td", { class: "cell-actions" },
        h("button", { class: "btn btn-sm btn-ghost", onclick: () => openMessageDetail(m), text: "详情" })),
    ])
  );
  const emptyText = page.exact
    ? (page.note || "未查询到匹配的消息（索引仅保留消息未过期期间的数据）")
    : "所选队列当前没有可拉取的消息";
  $("msgTbody").replaceChildren(...(rows.length ? rows : [emptyRow(8, emptyText)]));
}

/* ---------------- exact lookup: by MsgID / by Keys ---------------- */

function toggleExactBar(show) {
  $("msgExactBar").classList.toggle("hidden", !show);
  if (show) {
    switchExactMode($("msgExactMode").value);
    const target = $("msgExactMode").value === "id" ? $("msgExactId") : $("msgExactKey");
    setTimeout(() => target.focus(), 0);
  }
}

function switchExactMode(mode) {
  const byId = mode === "id";
  $("paneExactId").classList.toggle("hidden", !byId);
  $("paneExactTopic").classList.toggle("hidden", byId);
  $("paneExactKey").classList.toggle("hidden", byId);
  $("paneExactRange").classList.toggle("hidden", byId);
}

async function runExactQuery() {
  const mode = $("msgExactMode").value;
  // Validate before touching the table so a failed attempt does not leave
  // a spinner row in place.
  if (mode === "id") {
    if (!$("msgExactId").value.trim()) {
      toast("请输入 MsgID", "error");
      return;
    }
  } else {
    if (!$("msgExactTopic").value) {
      toast("请选择 Topic", "error");
      return;
    }
    if (!$("msgExactKey").value.trim()) {
      toast("请输入要查询的 Key", "error");
      return;
    }
  }
  const btn = $("msgExactQueryBtn");
  btn.disabled = true;
  $("msgTbody").replaceChildren(h("tr", {}, h("td", { colspan: 8, class: "empty-state" },
    h("span", { class: "spinner" }))));
  try {
    if (mode === "id") {
      const id = $("msgExactId").value.trim();
      const view = await api(`/api/messages/by-id?${new URLSearchParams({ msgId: id })}`);
      state.msgExactMode = "id";
      renderMessages({
        topic: view.topic,
        group: "",
        exact: true,
        exactLabel: `MsgID 精确查询 · ${id}`,
        messages: [view],
      });
      return;
    }
    const topic = $("msgExactTopic").value;
    const key = $("msgExactKey").value.trim();
    const end = Date.now();
    const begin = end - Number($("msgExactRange").value);
    const params = new URLSearchParams({
      topic,
      key,
      begin: String(begin),
      end: String(end),
    });
    const page = await api(`/api/messages/by-key?${params.toString()}`);
    state.msgExactMode = "key";
    page.exact = true;
    page.exactLabel = `Keys 精确查询 · ${topic} / ${key}`;
    renderMessages(page);
  } catch (err) {
    $("msgMeta").textContent = "";
    $("msgTbody").replaceChildren(h("tr", {}, h("td", { colspan: 8, class: "empty-state", text: err.message })));
    toast(err.message, "error");
  } finally {
    btn.disabled = false;
  }
}

function exitExactMode() {
  state.msgExactMode = "browse";
  $("msgExactBar").classList.add("hidden");
  $("msgExactId").value = "";
  $("msgExactKey").value = "";
}

function kvItem(label, value, mono) {
  return h("div", { class: "kv" }, [
    h("div", { class: "k", text: label }),
    h("div", { class: `v ${mono ? "mono" : ""}`, text: String(value ?? "-") }),
  ]);
}

function openMessageDetail(m) {
  const propEntries = Object.entries(m.properties || {});
  const body = h("div", {}, [
    h("div", { class: "summary-grid" }, [
      summaryItem("消费状态", m.consumeStatus === "consumed" ? "已消费" : m.consumeStatus === "pending" ? "未消费" : "未知",
        m.consumeStatus === "consumed" ? "ok" : m.consumeStatus === "pending" ? "warn" : ""),
      summaryItem("队列", `Q${m.queueId}`),
      summaryItem("Queue Offset", fmtNum(m.queueOffset)),
      summaryItem("重试次数", String(m.reconsumeTimes)),
    ]),
    h("div", { class: "kv-grid" }, [
      kvItem("MsgID", m.msgId, true),
      kvItem("Topic", m.topic, true),
      kvItem("Tag", m.tag || "-"),
      kvItem("Keys", m.keys || "-", true),
      kvItem("发送时间 (Born)", fmtTimeMs(m.bornTime)),
      kvItem("存储时间 (Store)", fmtTimeMs(m.storeTime)),
      kvItem("发送方地址", m.bornHost, true),
      kvItem("Broker 地址", m.storeHost, true),
      kvItem("消息体长度", `${fmtNum(m.bodyLength)} bytes`),
    ]),
    h("div", { class: "detail-title", text: "消息体 (Body)" }),
    h("pre", { class: "msg-body", text: m.body || "(empty)" }),
    h("div", { class: "detail-title", text: "消息轨迹（生产 / 消费）" }),
    messageTraceNode(m),
    h("div", { class: "detail-title", text: `消息属性 (${propEntries.length})` }),
    h("div", { class: "table-scroll" },
      h("table", { class: "prop-table" }, [
        h("tbody", {}, propEntries.length
          ? propEntries.map(([k, v]) => h("tr", {}, [
              h("td", { class: "mono", text: k }),
              h("td", { class: "mono", text: v }),
            ]))
          : [h("tr", {}, h("td", { colspan: 2, class: "empty-state", text: "无属性" }))]),
      ])),
  ]);
  openModal(`消息详情 · Q${m.queueId} #${m.queueOffset}`, body);
}

/* ---------------- message trace timeline ---------------- */

const TRACE_TYPE_LABEL = {
  Pub: "生产发送",
  SubBefore: "开始消费",
  SubAfter: "消费完成",
};

// messageTraceNode renders an async-loaded audit timeline. Trace data lives
// in RMQ_SYS_TRACE_TOPIC and only exists when producers/consumers run with
// enableMsgTrace=true; RocketMQ 4.9.7 records carry the consumer group but
// not the concrete client host, which is called out in the empty state.
function messageTraceNode(m) {
  const box = h("div", { class: "trace-box" }, [
    h("div", { class: "trace-loading" }, [
      h("span", { class: "spinner" }),
      h("span", { text: "正在查询消息轨迹…" }),
    ]),
  ]);
  const params = new URLSearchParams({ msgId: m.msgId });
  const uniqId = (m.properties && m.properties.UNIQ_KEY) || "";
  if (uniqId) params.set("uniqId", uniqId);
  api(`/api/messages/trace?${params.toString()}`)
    .then((data) => renderTraceEvents(box, data.events || []))
    .catch((err) => {
      box.replaceChildren(h("div", { class: "trace-error", text: `轨迹查询失败：${err.message}` }));
    });
  return box;
}

function traceMetaText(ev) {
  const parts = [];
  if (ev.groupName) parts.push(`消费组：${ev.groupName}`);
  if (ev.traceType === "Pub") {
    if (ev.storeHost) parts.push(`Broker：${ev.storeHost}`);
    if (ev.bodyLength) parts.push(`消息体：${fmtNum(ev.bodyLength)} bytes`);
    return parts.join(" · ");
  }
  if (ev.traceType === "SubBefore") {
    // retryTimes is omitted from JSON when zero, so treat absent as 0.
    parts.push(`第 ${(ev.retryTimes || 0) + 1} 次投递`);
    return parts.join(" · ");
  }
  if (typeof ev.success === "boolean") {
    parts.push(ev.success ? "消费成功" : "消费失败");
  }
  if (ev.costTime) parts.push(`耗时 ${fmtNum(ev.costTime)} ms`);
  if (ev.contextCode) parts.push(`上下文码 ${ev.contextCode}`);
  return parts.join(" · ");
}

function renderTraceEvents(box, events) {
  if (!events.length) {
    box.replaceChildren(
      h("div", { class: "empty-state trace-empty", text:
        "未查询到消息轨迹：生产/消费端可能未开启消息轨迹（enableMsgTrace），或轨迹已随 RMQ_SYS_TRACE_TOPIC 保留期清理。" }),
      h("div", { class: "trace-boundary", text:
        "注：RocketMQ 4.9.7 轨迹仅记录消费组、时间与成败，不含具体消费者机器地址；在线客户端可在「消费组」页查看连接信息。" }),
    );
    return;
  }
  const items = events.map((ev) => {
    const successCls = ev.traceType === "SubAfter" && typeof ev.success === "boolean"
      ? (ev.success ? " trace-ok" : " trace-fail")
      : "";
    return h("div", { class: `trace-item trace-${ev.traceType.toLowerCase()}` }, [
      h("div", { class: `trace-dot${successCls}` }),
      h("div", { class: "trace-body" }, [
        h("div", { class: "trace-head" }, [
          h("span", { class: "trace-type", text: TRACE_TYPE_LABEL[ev.traceType] || ev.traceType }),
          h("span", { class: "muted", text: fmtTimeMs(ev.timestamp) }),
        ]),
        h("div", { class: "trace-meta", text: traceMetaText(ev) }),
      ]),
    ]);
  });
  items.push(h("div", { class: "trace-boundary", text:
    "注：RocketMQ 4.9.7 轨迹仅记录消费组、时间与成败，不含具体消费者机器地址；在线客户端可在「消费组」页查看连接信息。" }));
  box.replaceChildren(...items);
}

/* ---------------- render orchestration ---------------- */

function renderAll() {
  const snap = state.snapshot;
  if (!snap) return;
  renderHeader(snap);
  renderDataError(snap);
  renderStats(snap);
  recordTrend(snap);
  renderTrendCharts();
  renderBrokers(snap);
  renderTopics(snap);
  renderGroups(snap);
  syncMessageFilters(snap);
}

/* ---------------- events ---------------- */

document.querySelectorAll(".tab").forEach((tab) => {
  tab.addEventListener("click", () => {
    document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
    tab.classList.add("active");
    state.activeTab = tab.dataset.tab;
    document.querySelectorAll(".tab").forEach((t) => {
      $(`panel-${t.dataset.tab}`).classList.toggle("hidden", t.dataset.tab !== state.activeTab);
    });
    // First visit to the message tab loads data immediately.
    if (state.activeTab === "messages" && !state.msgLoaded) loadMessages();
  });
});

$("topicSearch").addEventListener("input", (ev) => {
  state.topicFilter = ev.target.value;
  if (state.snapshot) renderTopics(state.snapshot);
});
$("createTopicBtn").addEventListener("click", openCreateTopic);

/* ---------------- message browser events ---------------- */

// Queue options are built dynamically from the selected topic's route;
// until the first snapshot arrives only the always-valid "全部队列" exists.
$("msgQueue").replaceChildren(h("option", { value: "-1", text: "全部队列" }));
$("msgQueryBtn").addEventListener("click", () => loadMessages());
$("msgSendBtn").addEventListener("click", openSendMessage);
$("msgExactToggleBtn").addEventListener("click", () => {
  toggleExactBar($("msgExactBar").classList.contains("hidden"));
});
$("msgExactBackBtn").addEventListener("click", exitExactMode);
$("msgExactMode").addEventListener("change", (ev) => switchExactMode(ev.target.value));
$("msgExactQueryBtn").addEventListener("click", runExactQuery);
["msgExactId", "msgExactKey"].forEach((id) => {
  $(id).addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") runExactQuery();
  });
});
$("msgTopic").addEventListener("change", async () => {
  state.msgLoaded = true; // keep the tab usable; explicit change triggers a reload
  // Rebuild the queue list before querying so queueId stays within range.
  await syncMessageQueueOptions($("msgTopic").value);
  if (state.activeTab === "messages") loadMessages();
});
["msgGroup", "msgQueue", "msgPosition", "msgLimit"].forEach((id) => {
  $(id).addEventListener("change", () => {
    state.msgLoaded = true; // keep the tab usable; explicit change triggers a reload
    if (state.activeTab === "messages") loadMessages();
  });
});

// Soft auto-refresh: silent, skipped while a modal is open or a request is
// in flight, so table interactions never get ripped out mid-click. Exact
// MsgID/Keys lookups are one-shot and must not be replaced by browse polls.
setInterval(() => {
  if (state.activeTab !== "messages" || !$("msgAuto").checked || state.msgLoading) return;
  if (state.msgExactMode !== "browse") return;
  if (!$("modalMask").classList.contains("hidden")) return;
  if (!$("msgTopic").value) return;
  loadMessages({ silent: true });
}, MSG_AUTO_REFRESH_MS);
$("modalClose").addEventListener("click", closeModal);
$("modalMask").addEventListener("click", (ev) => {
  if (ev.target === $("modalMask")) closeModal();
});
document.addEventListener("keydown", (ev) => {
  if (ev.key === "Escape" && !$("modalMask").classList.contains("hidden")) closeModal();
});

// Re-render charts at the new container width after a viewport change.
let chartResizeTimer = null;
window.addEventListener("resize", () => {
  clearTimeout(chartResizeTimer);
  chartResizeTimer = setTimeout(() => {
    if (state.trend.length) renderTrendCharts();
  }, 150);
});

connectStream();
refreshSnapshot();
