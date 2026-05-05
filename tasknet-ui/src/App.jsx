import { useState, useEffect, useRef, useCallback } from "react";

// ─────────────────────────────────────────────────────────────
// CONFIG
// ─────────────────────────────────────────────────────────────
const BROKER = "http://127.0.0.1:8000";
const POLL_MS = 2000;

// ─────────────────────────────────────────────────────────────
// MOCK DATA — used as fallback when broker is unreachable
// ─────────────────────────────────────────────────────────────
function buildMockStatus(tick) {
  const r = (a, b) => Math.floor(Math.random() * (b - a + 1)) + a;
  const workerStatuses = ["idle", "busy", "idle", "busy", "idle"];
  const workers = [
    { id: "worker_a1b2c3d4-e5f6", status: workerStatuses[tick % 5],       tags: ["gpu", "ml"],      tasks_completed: 18, tasks_failed: 1, last_heartbeat_age: r(1, 8) },
    { id: "worker_9z8y7x6w-5v4u", status: workerStatuses[(tick + 2) % 5], tags: ["cpu"],            tasks_completed: 14, tasks_failed: 2, last_heartbeat_age: r(1, 8) },
    { id: "worker_f0e1d2c3-b4a5", status: workerStatuses[(tick + 4) % 5], tags: ["cpu", "vision"],  tasks_completed: 10, tasks_failed: 1, last_heartbeat_age: r(1, 8) },
  ];
  return {
    queue_sizes: { high: r(0, 4), medium: r(1, 6), low: r(0, 8) },
    total_queue_size: r(2, 14),
    red_min_threshold: 5,
    red_max_threshold: 20,
    current_drop_probability: Math.random() * 0.4,
    workers,
    total_workers: 3,
    idle_workers: workers.filter(w => w.status === "idle").length,
    busy_workers: workers.filter(w => w.status === "busy").length,
    tasks_queued: r(2, 12),
    tasks_processing: r(0, 3),
    total_completed: 42 + tick * 2,
    total_failed: 4,
    total_submitted: 60 + tick * 3,
    total_retried: 3,
    total_cancelled: 2,
  };
}

function buildMockHistory() {
  const statuses = ["completed", "completed", "completed", "failed", "cancelled"];
  const priorities = ["high", "medium", "low"];
  const types = ["generic", "ml-inference", "image-proc", "data-agg", "transform"];
  return Array.from({ length: 18 }, (_, i) => ({
    task_id: `task_${i + 1}`,
    priority: priorities[i % 3],
    type: types[i % 5],
    status: statuses[i % 5],
    worker_id: i % 5 === 4 ? null : `worker_a${i}b${i}c${i}d${i}`,
    started: Date.now() / 1000 - 120 + i * 3,
    finished: Date.now() / 1000 - 100 + i * 3,
    retries: i % 7 === 0 ? 1 : 0,
  }));
}

// ─────────────────────────────────────────────────────────────
// REAL DATA HOOKS
// ─────────────────────────────────────────────────────────────

/**
 * Polls GET /status every POLL_MS ms.
 * Returns { data, connected } where data is live broker data or mock fallback.
 */
function useBrokerStatus() {
  const tickRef = useRef(0);
  const [connected, setConnected] = useState(false);
  const [data, setData] = useState(() => buildMockStatus(0));

  useEffect(() => {
    let cancelled = false;
    async function poll() {
      try {
        const r = await fetch(`${BROKER}/status`, { signal: AbortSignal.timeout(2000) });
        if (!r.ok) throw new Error("non-2xx");
        const json = await r.json();
        if (!cancelled) { setConnected(true); setData(json); }
      } catch {
        if (!cancelled) {
          setConnected(false);
          tickRef.current += 1;
          setData(buildMockStatus(tickRef.current));
        }
      }
    }
    poll();
    const id = setInterval(poll, POLL_MS);
    return () => { cancelled = true; clearInterval(id); };
  }, []);

  return { data, connected };
}

/**
 * Polls GET /history?limit=50 every POLL_MS*2 ms.
 * Falls back to stable mock history when offline.
 */
function useBrokerHistory(connected) {
  const mockRef = useRef(buildMockHistory());
  const [history, setHistory] = useState(mockRef.current);

  useEffect(() => {
    let cancelled = false;
    async function poll() {
      if (!connected) { setHistory(mockRef.current); return; }
      try {
        const r = await fetch(`${BROKER}/history?limit=50`, { signal: AbortSignal.timeout(2000) });
        if (!r.ok) throw new Error("non-2xx");
        const json = await r.json();
        if (!cancelled) setHistory(json.history || []);
      } catch {
        if (!cancelled) setHistory(mockRef.current);
      }
    }
    poll();
    const id = setInterval(poll, POLL_MS * 2);
    return () => { cancelled = true; clearInterval(id); };
  }, [connected]);

  return history;
}

// ─────────────────────────────────────────────────────────────
// DESIGN TOKENS
// ─────────────────────────────────────────────────────────────
const C = {
  bg:       "#07080f",
  bg1:      "#0d0f1a",
  bg2:      "#13162a",
  bg3:      "#1a1e35",
  border:   "#1e2340",
  border2:  "#252a45",
  cyan:     "#00e5ff",
  cyanDim:  "rgba(0,229,255,0.12)",
  cyanGlow: "rgba(0,229,255,0.25)",
  magenta:  "#ff2d78",
  magDim:   "rgba(255,45,120,0.12)",
  lime:     "#a3ff47",
  limeDim:  "rgba(163,255,71,0.12)",
  amber:    "#ffb830",
  ambDim:   "rgba(255,184,48,0.12)",
  purple:   "#c084fc",
  purDim:   "rgba(192,132,252,0.12)",
  text:     "#e8eaf6",
  text2:    "#7b82a8",
  text3:    "#3d4466",
};

const mono    = "'JetBrains Mono', 'Fira Code', monospace";
const display = "'Rajdhani', 'Orbitron', sans-serif";
const body    = "'DM Sans', sans-serif";

function glow(color, spread = 8) { return `0 0 ${spread}px ${color}`; }

// ─────────────────────────────────────────────────────────────
// MINI COMPONENTS
// ─────────────────────────────────────────────────────────────
function Pill({ label, color, dimColor }) {
  return (
    <span style={{
      display: "inline-flex", alignItems: "center",
      fontFamily: mono, fontSize: 10, letterSpacing: ".1em",
      textTransform: "uppercase", fontWeight: 700,
      padding: "2px 8px", borderRadius: 2,
      color, background: dimColor,
      border: `1px solid ${color}33`,
    }}>{label}</span>
  );
}

const STATUS_COLORS = {
  idle:       [C.lime,    C.limeDim],
  busy:       [C.amber,   C.ambDim],
  queued:     [C.cyan,    C.cyanDim],
  processing: [C.amber,   C.ambDim],
  completed:  [C.lime,    C.limeDim],
  failed:     [C.magenta, C.magDim],
  cancelled:  [C.text3,   C.bg3],
};
const PRIORITY_COLORS = {
  high:   [C.magenta, C.magDim],
  medium: [C.amber,   C.ambDim],
  low:    [C.cyan,    C.cyanDim],
};

function StatusPill({ status }) {
  const [c, d] = STATUS_COLORS[status] || [C.text2, C.bg3];
  return <Pill label={status} color={c} dimColor={d} />;
}
function PriorityPill({ priority }) {
  const [c, d] = PRIORITY_COLORS[priority] || [C.text2, C.bg3];
  return <Pill label={priority} color={c} dimColor={d} />;
}

function Tag({ label }) {
  return (
    <span style={{
      fontFamily: mono, fontSize: 9, letterSpacing: ".08em",
      textTransform: "uppercase", padding: "1px 6px", borderRadius: 2,
      color: C.purple, background: C.purDim, border: `1px solid ${C.purple}33`,
      margin: "1px",
    }}>{label}</span>
  );
}

function KpiCard({ label, value, color, sub, icon }) {
  return (
    <div style={{
      background: C.bg1, border: `1px solid ${C.border2}`,
      borderRadius: 6, padding: "18px 20px", position: "relative",
      overflow: "hidden", transition: "border-color .2s",
    }}
      onMouseEnter={e => e.currentTarget.style.borderColor = color + "66"}
      onMouseLeave={e => e.currentTarget.style.borderColor = C.border2}
    >
      <div style={{ position: "absolute", top: 0, left: 0, width: 2, height: "100%", background: color, boxShadow: glow(color) }} />
      <div style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".14em", textTransform: "uppercase", color: C.text3, marginBottom: 8 }}>{label}</div>
      <div style={{ fontFamily: display, fontSize: 32, fontWeight: 700, color, lineHeight: 1, textShadow: glow(color, 12) }}>
        {icon && <span style={{ fontSize: 18, marginRight: 6 }}>{icon}</span>}
        {value ?? "—"}
      </div>
      {sub && <div style={{ fontFamily: mono, fontSize: 10, color: C.text3, marginTop: 5 }}>{sub}</div>}
    </div>
  );
}

function Panel({ title, badge, children, style }) {
  return (
    <div style={{ background: C.bg1, border: `1px solid ${C.border}`, borderRadius: 6, overflow: "hidden", ...style }}>
      <div style={{
        display: "flex", alignItems: "center", gap: 10,
        padding: "10px 16px", borderBottom: `1px solid ${C.border}`,
        background: C.bg2,
      }}>
        <span style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".14em", textTransform: "uppercase", color: C.text2, flex: 1 }}>{title}</span>
        {badge && <span style={{ fontFamily: mono, fontSize: 9, color: C.text3, background: C.bg3, border: `1px solid ${C.border2}`, borderRadius: 2, padding: "2px 8px" }}>{badge}</span>}
      </div>
      <div style={{ padding: 16 }}>{children}</div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// THROUGHPUT SPARKLINE
// ─────────────────────────────────────────────────────────────
function Sparkline({ data, color }) {
  const max = Math.max(...data, 1);
  const W = 100, H = 40;
  const pts = data.map((v, i) => `${(i / (data.length - 1)) * W},${H - (v / max) * H}`).join(" ");
  const area = `M${pts} L${W},${H} L0,${H} Z`;
  return (
    <svg viewBox={`0 0 ${W} ${H}`} style={{ width: "100%", height: 44, overflow: "visible" }}>
      <defs>
        <linearGradient id="spark-grad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={color} stopOpacity=".35" />
          <stop offset="100%" stopColor={color} stopOpacity="0" />
        </linearGradient>
      </defs>
      <path d={`M${area}`} fill="url(#spark-grad)" />
      <polyline points={pts} fill="none" stroke={color} strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" />
      {data.length > 0 && (
        <circle
          cx={(data.length - 1) / (data.length - 1) * W}
          cy={H - (data[data.length - 1] / max) * H}
          r="3" fill={color}
          style={{ filter: `drop-shadow(0 0 4px ${color})` }}
        />
      )}
    </svg>
  );
}

// ─────────────────────────────────────────────────────────────
// QUEUE BAR
// ─────────────────────────────────────────────────────────────
function QueueBar({ label, value, max, color }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return (
    <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 10 }}>
      <span style={{ fontFamily: mono, fontSize: 10, letterSpacing: ".08em", textTransform: "uppercase", color, width: 52, flexShrink: 0 }}>{label}</span>
      <div style={{ flex: 1, height: 16, background: C.bg3, border: `1px solid ${C.border}`, borderRadius: 2, overflow: "hidden" }}>
        <div style={{
          height: "100%", width: `${pct}%`, background: color,
          boxShadow: `inset 0 0 8px ${color}44`,
          transition: "width .6s cubic-bezier(.4,0,.2,1)",
          borderRadius: 1,
        }} />
      </div>
      <span style={{ fontFamily: mono, fontSize: 12, color, width: 24, textAlign: "right" }}>{value}</span>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// WORKER HEALTH ROW
// ─────────────────────────────────────────────────────────────
function WorkerRow({ w }) {
  const hbPct = Math.max(0, 100 - (w.last_heartbeat_age / 30) * 100);
  const hbColor = hbPct > 60 ? C.lime : hbPct > 30 ? C.amber : C.magenta;
  return (
    <div style={{
      display: "grid", gridTemplateColumns: "1fr 80px 1fr 60px 60px 100px",
      alignItems: "center", gap: 12,
      padding: "10px 16px", borderBottom: `1px solid ${C.border}`,
      transition: "background .15s",
    }}
      onMouseEnter={e => e.currentTarget.style.background = C.bg2}
      onMouseLeave={e => e.currentTarget.style.background = "transparent"}
    >
      <span style={{ fontFamily: mono, fontSize: 10, color: C.text2, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
        …{w.id.slice(-14)}
      </span>
      <StatusPill status={w.status} />
      <div>{(w.tags || []).map(t => <Tag key={t} label={t} />)}</div>
      <span style={{ fontFamily: mono, fontSize: 12, color: C.lime, textAlign: "center" }}>{w.tasks_completed}</span>
      <span style={{ fontFamily: mono, fontSize: 12, color: C.magenta, textAlign: "center" }}>{w.tasks_failed}</span>
      <div>
        <div style={{ height: 6, background: C.bg3, borderRadius: 2, overflow: "hidden" }}>
          <div style={{ height: "100%", width: `${hbPct}%`, background: hbColor, boxShadow: `0 0 6px ${hbColor}`, transition: "width .4s, background .4s" }} />
        </div>
        <div style={{ fontFamily: mono, fontSize: 9, color: C.text3, marginTop: 3 }}>{w.last_heartbeat_age}s ago</div>
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// EVENT LOG
// ─────────────────────────────────────────────────────────────
const LOG_COLORS = { INFO: C.cyan, WARN: C.amber, ERROR: C.magenta, OK: C.lime };
function useLog() {
  const [entries, setEntries] = useState([
    { id: 0, ts: "09:41:01", level: "OK",    msg: "Broker started on port 8000" },
    { id: 1, ts: "09:41:03", level: "INFO",  msg: "Worker worker_a1b2 registered [tags: gpu, ml]" },
    { id: 2, ts: "09:41:05", level: "INFO",  msg: "Worker worker_9z8y registered [tags: cpu]" },
    { id: 3, ts: "09:41:12", level: "INFO",  msg: "task_1 (high) → worker_a1b2" },
    { id: 4, ts: "09:41:14", level: "OK",    msg: "task_1 completed in 2.1s" },
    { id: 5, ts: "09:41:20", level: "WARN",  msg: "RED drop triggered — queue=6, p=0.45" },
    { id: 6, ts: "09:41:30", level: "ERROR", msg: "task_5 failed: Simulated task failure" },
    { id: 7, ts: "09:41:31", level: "INFO",  msg: "task_5 re-queued after failure" },
  ]);
  const ctr = useRef(8);
  useEffect(() => {
    const msgs = [
      ["INFO",  "task dispatched to worker"],
      ["OK",    "task completed successfully"],
      ["WARN",  "heartbeat delayed — worker slow?"],
      ["INFO",  "new task submitted (medium priority)"],
      ["OK",    "worker idle after task completion"],
      ["ERROR", "task failed: timeout exceeded"],
    ];
    const id = setInterval(() => {
      const [level, msg] = msgs[ctr.current % msgs.length];
      const ts = new Date().toLocaleTimeString("en-GB");
      setEntries(e => [{ id: ctr.current, ts, level, msg: `task_${ctr.current} — ${msg}` }, ...e.slice(0, 59)]);
      ctr.current++;
    }, 2800);
    return () => clearInterval(id);
  }, []);
  return entries;
}

// ─────────────────────────────────────────────────────────────
// SUBMIT PAGE
// ─────────────────────────────────────────────────────────────
function SubmitPage({ onToast }) {
  const [form, setForm] = useState({ type: "generic", duration: 3, priority: "medium", params: '{"value": 42}', required_tag: "" });
  const [loading, setLoading] = useState(false);
  const [taskId, setTaskId] = useState(null);
  const [cancelId, setCancelId] = useState("");
  const [retryId, setRetryId] = useState("");

  const set = (k, v) => setForm(f => ({ ...f, [k]: v }));

  const handleSubmit = async () => {
    setLoading(true);
    try {
      let params = {};
      try { params = JSON.parse(form.params); } catch {}
      const body = { type: form.type, duration: Number(form.duration), priority: form.priority, params };
      if (form.required_tag) body.required_tag = form.required_tag;
      const r = await fetch(`${BROKER}/submit`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
      const data = await r.json();
      if (r.ok) { setTaskId(data.task_id); onToast("ok", `Task ${data.task_id} queued (${form.priority})`); }
      else onToast("error", data.reason || "Submission failed");
    } catch { onToast("warn", "Could not reach broker — showing mock"); setTaskId(`task_mock_${Date.now()}`); }
    setLoading(false);
  };

  const handleCancel = async () => {
    if (!cancelId) return;
    try {
      const r = await fetch(`${BROKER}/cancel/${cancelId}`, { method: "POST" });
      const d = await r.json();
      r.ok ? onToast("ok", `Task ${cancelId} cancelled`) : onToast("error", d.error);
    } catch { onToast("warn", "Mock: cancel sent"); }
    setCancelId("");
  };

  const handleRetry = async () => {
    if (!retryId) return;
    try {
      const r = await fetch(`${BROKER}/retry/${retryId}`, { method: "POST" });
      const d = await r.json();
      r.ok ? onToast("ok", `Task ${retryId} re-queued (retry #${d.retries})`) : onToast("error", d.error);
    } catch { onToast("warn", "Mock: retry sent"); }
    setRetryId("");
  };

  const inputStyle = {
    background: C.bg2, border: `1px solid ${C.border2}`, borderRadius: 4,
    color: C.text, fontFamily: mono, fontSize: 12, padding: "9px 12px",
    outline: "none", width: "100%", transition: "border-color .2s",
  };
  const focusStyle = e => e.target.style.borderColor = C.cyan;
  const blurStyle  = e => e.target.style.borderColor = C.border2;

  return (
    <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 20 }}>
      {/* Submit */}
      <Panel title="Submit New Task" badge="POST /submit">
        <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12 }}>
            <div>
              <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Task Type</label>
              <input value={form.type} onChange={e => set("type", e.target.value)} onFocus={focusStyle} onBlur={blurStyle} style={inputStyle} />
            </div>
            <div>
              <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Duration (s)</label>
              <input type="number" min={1} max={30} value={form.duration} onChange={e => set("duration", e.target.value)} onFocus={focusStyle} onBlur={blurStyle} style={inputStyle} />
            </div>
          </div>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12 }}>
            <div>
              <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Priority</label>
              <select value={form.priority} onChange={e => set("priority", e.target.value)} onFocus={focusStyle} onBlur={blurStyle} style={{ ...inputStyle, cursor: "pointer" }}>
                <option value="high">high</option>
                <option value="medium">medium</option>
                <option value="low">low</option>
              </select>
            </div>
            <div>
              <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Required Tag</label>
              <input placeholder="e.g. gpu" value={form.required_tag} onChange={e => set("required_tag", e.target.value)} onFocus={focusStyle} onBlur={blurStyle} style={{ ...inputStyle, color: C.purple }} />
            </div>
          </div>
          <div>
            <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Params (JSON)</label>
            <textarea value={form.params} onChange={e => set("params", e.target.value)} onFocus={focusStyle} onBlur={blurStyle} rows={3} style={{ ...inputStyle, resize: "vertical" }} />
          </div>
          <button onClick={handleSubmit} disabled={loading} style={{
            background: loading ? C.bg3 : C.cyan, color: C.bg, border: "none",
            borderRadius: 4, fontFamily: mono, fontSize: 11, letterSpacing: ".1em",
            textTransform: "uppercase", fontWeight: 700, padding: "11px 0", cursor: loading ? "not-allowed" : "pointer",
            boxShadow: loading ? "none" : glow(C.cyan, 12), transition: "all .2s",
          }}>{loading ? "Submitting…" : "Submit Task"}</button>
          {taskId && (
            <div style={{ fontFamily: mono, fontSize: 11, color: C.lime, padding: "8px 12px", background: C.limeDim, borderRadius: 4, border: `1px solid ${C.lime}33` }}>
              ✓ Queued → <span style={{ color: C.text }}>{taskId}</span>
            </div>
          )}
        </div>
      </Panel>

      {/* Cancel, Retry, CLI */}
      <div style={{ display: "flex", flexDirection: "column", gap: 20 }}>
        <Panel title="Cancel Task" badge="POST /cancel/{id}">
          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            <div>
              <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Task ID</label>
              <input placeholder="task_5" value={cancelId} onChange={e => setCancelId(e.target.value)} onFocus={focusStyle} onBlur={blurStyle} style={inputStyle} />
            </div>
            <button onClick={handleCancel} style={{
              background: "transparent", color: C.magenta, border: `1px solid ${C.magenta}55`,
              borderRadius: 4, fontFamily: mono, fontSize: 11, letterSpacing: ".1em",
              textTransform: "uppercase", fontWeight: 700, padding: "11px 0", cursor: "pointer",
              transition: "all .2s",
            }}
              onMouseEnter={e => { e.target.style.background = C.magDim; e.target.style.boxShadow = glow(C.magenta, 8); }}
              onMouseLeave={e => { e.target.style.background = "transparent"; e.target.style.boxShadow = "none"; }}
            >Cancel Task</button>
          </div>
        </Panel>

        <Panel title="Retry Task" badge="POST /retry/{id}">
          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            <div>
              <label style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, display: "block", marginBottom: 6 }}>Task ID</label>
              <input placeholder="task_5" value={retryId} onChange={e => setRetryId(e.target.value)} onFocus={focusStyle} onBlur={blurStyle} style={inputStyle} />
            </div>
            <button onClick={handleRetry} style={{
              background: "transparent", color: C.lime, border: `1px solid ${C.lime}55`,
              borderRadius: 4, fontFamily: mono, fontSize: 11, letterSpacing: ".1em",
              textTransform: "uppercase", fontWeight: 700, padding: "11px 0", cursor: "pointer",
              transition: "all .2s",
            }}
              onMouseEnter={e => { e.target.style.background = C.limeDim; e.target.style.boxShadow = glow(C.lime, 8); }}
              onMouseLeave={e => { e.target.style.background = "transparent"; e.target.style.boxShadow = "none"; }}
            >Retry Task</button>
          </div>
        </Panel>

        <Panel title="CLI Reference" badge="client.py">
          <div style={{ fontFamily: mono, fontSize: 10, color: C.text3, lineHeight: 2 }}>
            {[
              ["submit (high)",  "python client.py --action submit --priority high"],
              ["loop test",      "python client.py --action loop --count 20"],
              ["tag route",      "python client.py --action submit --required-tag gpu"],
              ["history",        "python client.py --action history --limit 20"],
              ["cancel",         "python client.py --action cancel --task-id task_5"],
              ["system status",  "python client.py --action system"],
            ].map(([k, v]) => (
              <div key={k} style={{ marginBottom: 4 }}>
                <span style={{ color: C.cyan }}>{k}</span>
                <span style={{ color: C.text3 }}> → </span>
                <span style={{ color: C.text2 }}>{v}</span>
              </div>
            ))}
          </div>
        </Panel>
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// TASKS PAGE
// ─────────────────────────────────────────────────────────────
function TasksPage({ history }) {
  const [filter, setFilter] = useState("all");
  const filters = ["all", "completed", "failed", "cancelled", "high", "medium", "low"];
  const shown = history.filter(t =>
    filter === "all" ? true :
    ["high", "medium", "low"].includes(filter) ? t.priority === filter : t.status === filter
  );

  return (
    <div>
      <div style={{ display: "flex", gap: 8, flexWrap: "wrap", marginBottom: 16 }}>
        {filters.map(f => (
          <button key={f} onClick={() => setFilter(f)} style={{
            fontFamily: mono, fontSize: 9, letterSpacing: ".1em",
            textTransform: "uppercase", padding: "5px 12px", borderRadius: 2,
            border: `1px solid ${filter === f ? C.cyan : C.border2}`,
            background: filter === f ? C.cyanDim : "transparent",
            color: filter === f ? C.cyan : C.text3,
            cursor: "pointer", transition: "all .15s",
          }}>{f}</button>
        ))}
        <span style={{ marginLeft: "auto", fontFamily: mono, fontSize: 10, color: C.text3, alignSelf: "center" }}>
          {shown.length} tasks
        </span>
      </div>

      <div style={{ background: C.bg1, border: `1px solid ${C.border}`, borderRadius: 6, overflow: "hidden" }}>
        <div style={{
          display: "grid", gridTemplateColumns: "90px 80px 120px 100px 1fr 80px 50px",
          padding: "8px 16px", borderBottom: `1px solid ${C.border}`,
          background: C.bg2,
        }}>
          {["Task ID", "Priority", "Type", "Status", "Worker", "Duration", "Retries"].map(h => (
            <span key={h} style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3 }}>{h}</span>
          ))}
        </div>
        {shown.length === 0 ? (
          <div style={{ textAlign: "center", padding: 40, fontFamily: mono, fontSize: 11, color: C.text3 }}>No tasks match filter</div>
        ) : shown.map((t, i) => {
          const dur = t.started && t.finished ? `${(t.finished - t.started).toFixed(1)}s` : "—";
          return (
            <div key={t.task_id} style={{
              display: "grid", gridTemplateColumns: "90px 80px 120px 100px 1fr 80px 50px",
              alignItems: "center", gap: 0, padding: "10px 16px",
              borderBottom: i < shown.length - 1 ? `1px solid ${C.border}` : "none",
              transition: "background .15s",
            }}
              onMouseEnter={e => e.currentTarget.style.background = C.bg2}
              onMouseLeave={e => e.currentTarget.style.background = "transparent"}
            >
              <span style={{ fontFamily: mono, fontSize: 11, color: C.cyan }}>{t.task_id}</span>
              <PriorityPill priority={t.priority} />
              <span style={{ fontFamily: mono, fontSize: 10, color: C.text2 }}>{t.type || "—"}</span>
              <StatusPill status={t.status} />
              <span style={{ fontFamily: mono, fontSize: 9, color: C.text3, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {t.worker_id ? `…${t.worker_id.slice(-10)}` : "—"}
              </span>
              <span style={{ fontFamily: mono, fontSize: 11, color: C.text2 }}>{dur}</span>
              <span style={{ fontFamily: mono, fontSize: 11, color: t.retries > 0 ? C.amber : C.text3 }}>{t.retries ?? 0}</span>
            </div>
          );
        })}
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// WORKERS PAGE
// ─────────────────────────────────────────────────────────────
function WorkersPage({ status }) {
  const workers = status?.workers || [];
  return (
    <div>
      <div style={{ display: "grid", gridTemplateColumns: "repeat(3, 1fr)", gap: 16, marginBottom: 20 }}>
        <KpiCard label="Total Workers" value={status?.total_workers} color={C.cyan} sub="connected" />
        <KpiCard label="Idle"          value={status?.idle_workers}  color={C.lime} sub="ready for tasks" />
        <KpiCard label="Busy"          value={status?.busy_workers}  color={C.amber} sub="processing" />
      </div>
      <Panel title="Worker Registry" badge={`${workers.length} nodes`}>
        <div>
          <div style={{
            display: "grid", gridTemplateColumns: "1fr 80px 1fr 60px 60px 100px",
            alignItems: "center", gap: 12, padding: "8px 16px",
            borderBottom: `1px solid ${C.border}`, background: C.bg2, borderRadius: "4px 4px 0 0",
          }}>
            {["Worker ID", "Status", "Tags", "Done", "Fails", "Heartbeat"].map(h => (
              <span key={h} style={{ fontFamily: mono, fontSize: 9, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3 }}>{h}</span>
            ))}
          </div>
          {workers.length === 0 ? (
            <div style={{ textAlign: "center", padding: 40, fontFamily: mono, fontSize: 11, color: C.text3 }}>No workers connected — run: python worker.py</div>
          ) : workers.map(w => <WorkerRow key={w.id} w={w} />)}
        </div>
      </Panel>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// OVERVIEW PAGE
// ─────────────────────────────────────────────────────────────
function OverviewPage({ status, tpHistory }) {
  if (!status) return <div style={{ fontFamily: mono, fontSize: 12, color: C.text3, padding: 40, textAlign: "center" }}>Connecting to broker…</div>;
  const maxQ    = status.red_max_threshold || 20;
  const totalQ  = status.total_queue_size || 0;
  const redPct  = Math.min(100, (totalQ / maxQ) * 100);
  const redColor = redPct < 40 ? C.lime : redPct < 70 ? C.amber : C.magenta;
  const minPct  = ((status.red_min_threshold || 5) / maxQ) * 100;

  return (
    <div>
      {/* KPI Strip row 1 */}
      <div style={{ display: "grid", gridTemplateColumns: "repeat(4, 1fr)", gap: 12, marginBottom: 20 }}>
        <KpiCard label="Queue Depth"   value={totalQ}                color={C.amber}   sub={`${status.queue_sizes?.high||0}H · ${status.queue_sizes?.medium||0}M · ${status.queue_sizes?.low||0}L`} />
        <KpiCard label="Completed"     value={status.total_completed} color={C.lime}    sub="all time" />
        <KpiCard label="Failed"        value={status.total_failed}    color={C.magenta} sub="all time" />
        <KpiCard label="Active Workers" value={status.total_workers}  color={C.cyan}    sub={`${status.idle_workers} idle · ${status.busy_workers} busy`} />
      </div>
      {/* KPI Strip row 2 */}
      <div style={{ display: "grid", gridTemplateColumns: "repeat(4, 1fr)", gap: 12, marginBottom: 20 }}>
        <KpiCard label="Processing"  value={status.tasks_processing}                                color={C.purple} sub="right now" />
        <KpiCard label="Drop Prob"   value={`${((status.current_drop_probability||0) * 100).toFixed(1)}%`} color={redColor}  sub="RED congestion" />
        <KpiCard label="Submitted"   value={status.total_submitted}                                color={C.cyan}   sub="accepted" />
        <KpiCard label="Retried"     value={status.total_retried}                                  color={C.amber}  sub="re-queued" />
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 16, marginBottom: 16 }}>
        {/* Priority Queues */}
        <Panel title="Priority Queues" badge={`${totalQ} total`}>
          <QueueBar label="HIGH"   value={status.queue_sizes?.high   || 0} max={maxQ} color={C.magenta} />
          <QueueBar label="MEDIUM" value={status.queue_sizes?.medium || 0} max={maxQ} color={C.amber} />
          <QueueBar label="LOW"    value={status.queue_sizes?.low    || 0} max={maxQ} color={C.cyan} />
        </Panel>

        {/* RED Gauge */}
        <Panel title="RED Congestion Control" badge={`p = ${(status.current_drop_probability||0).toFixed(3)}`}>
          <div style={{ marginBottom: 16 }}>
            <div style={{ position: "relative", height: 24, background: C.bg3, border: `1px solid ${C.border}`, borderRadius: 2, overflow: "hidden", marginBottom: 8 }}>
              <div style={{
                height: "100%", width: `${redPct}%`,
                background: `linear-gradient(90deg, ${C.lime}, ${C.amber}, ${C.magenta})`,
                backgroundSize: `${(1 / (redPct / 100 || 0.01)) * 100}%`,
                boxShadow: `0 0 12px ${redColor}66`,
                transition: "width .6s ease",
              }} />
              <div style={{ position: "absolute", top: 0, bottom: 0, left: `${minPct}%`, width: 1, background: C.amber, opacity: .7 }} />
            </div>
            <div style={{ display: "flex", justifyContent: "space-between", fontFamily: mono, fontSize: 9, color: C.text3 }}>
              <span>0</span>
              <span style={{ color: C.amber }}>min={status.red_min_threshold}</span>
              <span style={{ color: C.magenta }}>max={status.red_max_threshold}</span>
            </div>
          </div>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr 1fr", gap: 8 }}>
            {[
              ["Min Thresh", status.red_min_threshold, C.amber],
              ["Max Thresh", status.red_max_threshold, C.magenta],
              ["Current Q",  totalQ,                   redColor],
            ].map(([l, v, c]) => (
              <div key={l} style={{ textAlign: "center", background: C.bg2, borderRadius: 4, padding: "10px 8px" }}>
                <div style={{ fontFamily: mono, fontSize: 8, letterSpacing: ".1em", textTransform: "uppercase", color: C.text3, marginBottom: 4 }}>{l}</div>
                <div style={{ fontFamily: display, fontSize: 22, fontWeight: 700, color: c, textShadow: glow(c, 8) }}>{v}</div>
              </div>
            ))}
          </div>
        </Panel>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 16 }}>
        {/* Throughput */}
        <Panel title="Throughput History" badge="tasks completed / tick">
          <Sparkline data={tpHistory} color={C.cyan} />
          <div style={{ display: "flex", justifyContent: "space-between", marginTop: 6, fontFamily: mono, fontSize: 9, color: C.text3 }}>
            <span>30 ticks ago</span>
            <span style={{ color: C.lime }}>peak: {Math.max(...tpHistory, 0)}</span>
            <span>now</span>
          </div>
        </Panel>

        {/* Worker Snapshot */}
        <Panel title="Worker Snapshot" badge={`${status.total_workers} nodes`}>
          {(status.workers || []).length === 0 ? (
            <div style={{ textAlign: "center", padding: 20, fontFamily: mono, fontSize: 10, color: C.text3 }}>No workers</div>
          ) : (status.workers || []).map(w => (
            <div key={w.id} style={{ display: "flex", alignItems: "center", gap: 10, marginBottom: 10, padding: "8px 12px", background: C.bg2, borderRadius: 4, border: `1px solid ${C.border}` }}>
              <div style={{
                width: 8, height: 8, borderRadius: "50%",
                background: w.status === "idle" ? C.lime : C.amber,
                boxShadow: glow(w.status === "idle" ? C.lime : C.amber, 6),
                flexShrink: 0,
              }} />
              <span style={{ fontFamily: mono, fontSize: 10, color: C.text2, flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                …{w.id.slice(-14)}
              </span>
              <StatusPill status={w.status} />
              <span style={{ fontFamily: mono, fontSize: 10, color: C.lime }}>{w.tasks_completed}✓</span>
              {(w.tags || []).map(t => <Tag key={t} label={t} />)}
            </div>
          ))}
        </Panel>
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// LOG PAGE
// ─────────────────────────────────────────────────────────────
function LogPage({ entries }) {
  return (
    <Panel title="Live Event Log" badge={`${entries.length} entries`}>
      <div style={{
        background: C.bg, border: `1px solid ${C.border}`, borderRadius: 4,
        height: 520, overflowY: "auto", padding: 12,
        fontFamily: mono, fontSize: 11, lineHeight: 1.8,
      }}>
        {entries.map(e => (
          <div key={e.id} style={{ display: "flex", gap: 12 }}>
            <span style={{ color: C.text3, flexShrink: 0 }}>{e.ts}</span>
            <span style={{ color: LOG_COLORS[e.level] || C.text2, width: 40, flexShrink: 0, textShadow: glow(LOG_COLORS[e.level] || C.text2, 6) }}>{e.level}</span>
            <span style={{ color: C.text2 }}>{e.msg}</span>
          </div>
        ))}
      </div>
    </Panel>
  );
}

// ─────────────────────────────────────────────────────────────
// TOAST SYSTEM
// ─────────────────────────────────────────────────────────────
function ToastContainer({ toasts }) {
  const toastBorders = { ok: C.lime, warn: C.amber, error: C.magenta };
  return (
    <div style={{ position: "fixed", bottom: 24, right: 24, zIndex: 9999, display: "flex", flexDirection: "column", gap: 8, alignItems: "flex-end" }}>
      {toasts.map(t => (
        <div key={t.id} style={{
          fontFamily: mono, fontSize: 11, background: C.bg2,
          border: `1px solid ${C.border2}`, borderLeft: `3px solid ${toastBorders[t.type] || C.text2}`,
          borderRadius: 4, padding: "10px 16px", color: C.text,
          maxWidth: 320, boxShadow: `0 4px 20px rgba(0,0,0,.6)`,
          animation: "slideIn .2s ease",
        }}>
          {t.msg}
        </div>
      ))}
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// ROOT APP
// ─────────────────────────────────────────────────────────────
const TABS = ["Overview", "Workers", "Tasks", "Submit", "Log"];

export default function App() {
  const [activeTab, setActiveTab] = useState("Overview");
  const [toasts, setToasts]       = useState([]);
  const toastCtr                  = useRef(0);

  // ── Real data (falls back to mock automatically) ──────────
  const { data: status, connected } = useBrokerStatus();
  const history                     = useBrokerHistory(connected);
  const logEntries                  = useLog();

  // Throughput sparkline — driven by total_completed changes
  const tpHistory    = useRef(Array(30).fill(0));
  const prevCompleted = useRef(null);
  useEffect(() => {
    const cur = status?.total_completed ?? 0;
    const delta = prevCompleted.current !== null ? Math.max(0, cur - prevCompleted.current) : 0;
    prevCompleted.current = cur;
    tpHistory.current = [...tpHistory.current.slice(1), delta];
  }, [status]);

  const addToast = useCallback((type, msg) => {
    const id = toastCtr.current++;
    setToasts(t => [...t, { id, type, msg }]);
    setTimeout(() => setToasts(t => t.filter(x => x.id !== id)), 3500);
  }, []);

  return (
    <div style={{ background: C.bg, minHeight: "100vh", color: C.text, fontFamily: body }}>
      <style>{`
        @import url('https://fonts.googleapis.com/css2?family=Rajdhani:wght@500;700&family=JetBrains+Mono:wght@400;700&family=DM+Sans:wght@300;400;500&display=swap');
        * { box-sizing: border-box; }
        ::-webkit-scrollbar { width: 5px; height: 5px; }
        ::-webkit-scrollbar-track { background: transparent; }
        ::-webkit-scrollbar-thumb { background: ${C.border2}; border-radius: 3px; }
        @keyframes slideIn { from { opacity:0; transform: translateX(20px); } to { opacity:1; transform: translateX(0); } }
        @keyframes blink { 0%,100%{opacity:1} 50%{opacity:.3} }
        select option { background: ${C.bg2}; }
      `}</style>

      {/* HEADER */}
      <div style={{
        position: "sticky", top: 0, zIndex: 100,
        background: C.bg1, borderBottom: `1px solid ${C.border}`,
        display: "flex", alignItems: "center", height: 52,
      }}>
        {/* Logo */}
        <div style={{
          padding: "0 24px", borderRight: `1px solid ${C.border}`,
          height: "100%", display: "flex", alignItems: "center", gap: 12,
          fontFamily: display, fontSize: 16, fontWeight: 700,
          color: C.cyan, letterSpacing: ".15em", textTransform: "uppercase",
          textShadow: glow(C.cyan, 10),
        }}>
          <svg width="18" height="18" viewBox="0 0 18 18" fill="none">
            <polygon points="9,1 17,5 17,13 9,17 1,13 1,5" stroke={C.cyan} strokeWidth="1.2" fill={C.cyanDim} />
            <polygon points="9,4 14,7 14,11 9,14 4,11 4,7" stroke={C.cyan} strokeWidth=".8" fill="none" opacity=".5" />
            <circle cx="9" cy="9" r="2" fill={C.cyan} />
          </svg>
          TaskNet
        </div>

        {/* Tabs */}
        <div style={{ display: "flex", height: "100%" }}>
          {TABS.map(tab => (
            <button key={tab} onClick={() => setActiveTab(tab)} style={{
              fontFamily: mono, fontSize: 10, letterSpacing: ".1em",
              textTransform: "uppercase", padding: "0 20px",
              border: "none", borderRight: `1px solid ${C.border}`,
              background: activeTab === tab ? C.bg2 : "transparent",
              color: activeTab === tab ? C.cyan : C.text3,
              cursor: "pointer", position: "relative", transition: "all .15s",
              boxShadow: activeTab === tab ? `inset 0 -2px 0 ${C.cyan}` : "none",
            }}
              onMouseEnter={e => { if (activeTab !== tab) e.target.style.color = C.text2; }}
              onMouseLeave={e => { if (activeTab !== tab) e.target.style.color = C.text3; }}
            >{tab}</button>
          ))}
        </div>

        {/* Right status bar */}
        <div style={{ marginLeft: "auto", display: "flex", alignItems: "center", height: "100%" }}>
          {/* Data source badge */}
          {!connected && (
            <div style={{
              padding: "0 14px", borderLeft: `1px solid ${C.border}`,
              fontFamily: mono, fontSize: 9, color: C.amber,
              height: "100%", display: "flex", alignItems: "center",
            }}>
              MOCK DATA
            </div>
          )}
          {/* Live / Offline dot */}
          <div style={{
            display: "flex", alignItems: "center", gap: 8, padding: "0 20px",
            borderLeft: `1px solid ${C.border}`,
            fontFamily: mono, fontSize: 9, letterSpacing: ".1em",
            color: connected ? C.lime : C.magenta,
          }}>
            <div style={{
              width: 7, height: 7, borderRadius: "50%",
              background: connected ? C.lime : C.magenta,
              boxShadow: glow(connected ? C.lime : C.magenta, 6),
              animation: connected ? "blink 2s infinite" : "none",
            }} />
            {connected ? "LIVE" : "OFFLINE"}
          </div>
          <div style={{
            padding: "0 16px", borderLeft: `1px solid ${C.border}`,
            fontFamily: mono, fontSize: 9, color: C.text3, height: "100%",
            display: "flex", alignItems: "center", gap: 8,
          }}>
            <span style={{ color: C.cyan }}>↺</span> AUTO {POLL_MS / 1000}s
          </div>
        </div>
      </div>

      {/* PAGE CONTENT */}
      <div style={{ padding: 24, maxWidth: 1400, margin: "0 auto" }}>
        {activeTab === "Overview" && <OverviewPage status={status} tpHistory={[...tpHistory.current]} />}
        {activeTab === "Workers"  && <WorkersPage  status={status} />}
        {activeTab === "Tasks"    && <TasksPage    history={history} />}
        {activeTab === "Submit"   && <SubmitPage   onToast={addToast} />}
        {activeTab === "Log"      && <LogPage      entries={logEntries} />}
      </div>

      <ToastContainer toasts={toasts} />
    </div>
  );
}
