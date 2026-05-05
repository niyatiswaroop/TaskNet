# broker.py  — Enhanced Version
# New Features:
#   1. Priority Queue (high / medium / low)  — Module A
#   2. Live Web Dashboard (served at GET /)  — Module B
#   3. Task Cancellation & Retry + /history — Module C
#   4. Least-Busy Load Balancing + Worker Tags — Module D

import socket
import threading
import queue
import json
import time
import random
import sys
import collections
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
HTTP_PORT = 8000
TCP_PORT  = 8001
UDP_PORT  = 8002
HOST      = '0.0.0.0'

HEARTBEAT_TIMEOUT = 30   # seconds before a worker is considered dead

# RED parameters
RED_MIN_THRESH = 5
RED_MAX_THRESH = 20
RED_MAX_PROB   = 0.8

# Priority levels (lower number = higher priority when we pick from queues)
PRIORITY_LEVELS = ['high', 'medium', 'low']
PRIORITY_MAP    = {'high': 0, 'medium': 1, 'low': 2}

# ---------------------------------------------------------------------------
# Global Shared State
# ---------------------------------------------------------------------------

# MODULE A – Three separate FIFO queues, one per priority
priority_queues = {
    'high':   queue.Queue(),
    'medium': queue.Queue(),
    'low':    queue.Queue(),
}

# workers dict: { worker_id: { address, tcp_conn, status, last_heartbeat,
#                               tasks_completed, tasks_failed, tags } }
workers = {}

# tasks dict:   { task_id: { status, priority, type, duration, params,
#                             submitted, started, finished, result,
#                             worker_id, retries } }
tasks = {}

# MODULE C – finished task history ring-buffer (last 200 entries)
task_history = collections.deque(maxlen=200)

# Stats counters
stats = {
    'total_submitted': 0,
    'total_rejected':  0,
    'total_completed': 0,
    'total_failed':    0,
    'total_retried':   0,
    'total_cancelled': 0,
}

worker_lock  = threading.Lock()
tasks_lock   = threading.Lock()
stats_lock   = threading.Lock()
task_id_counter = 0
task_id_lock    = threading.Lock()

# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------

def get_next_task_id():
    global task_id_counter
    with task_id_lock:
        task_id_counter += 1
        return f"task_{task_id_counter}"

def total_queue_size():
    return sum(q.qsize() for q in priority_queues.values())

def calculate_drop_probability(qsize):
    if qsize < RED_MIN_THRESH:
        return 0.0
    if qsize >= RED_MAX_THRESH:
        return 1.0
    return RED_MAX_PROB * (qsize - RED_MIN_THRESH) / (RED_MAX_THRESH - RED_MIN_THRESH)

def enqueue_task(task_data):
    """Put a task into the correct priority queue."""
    p = task_data.get('priority', 'medium')
    if p not in priority_queues:
        p = 'medium'
        task_data['priority'] = p
    priority_queues[p].put(task_data)

def dequeue_task_nowait():
    """
    MODULE A – Priority-aware dequeue.
    Try high first, then medium, then low.
    Returns task_data or raises queue.Empty.
    """
    for level in PRIORITY_LEVELS:
        try:
            return priority_queues[level].get_nowait()
        except queue.Empty:
            continue
    raise queue.Empty

def get_system_status():
    with worker_lock:
        worker_list = [
            {
                'id':               wid,
                'status':           info.get('status'),
                'tags':             info.get('tags', []),
                'tasks_completed':  info.get('tasks_completed', 0),
                'tasks_failed':     info.get('tasks_failed', 0),
                'last_heartbeat_age': round(time.time() - info.get('last_heartbeat', 0), 1),
            }
            for wid, info in workers.items()
        ]
    with tasks_lock:
        tasks_processing = sum(1 for t in tasks.values() if t.get('status') == 'processing')
        tasks_queued     = sum(1 for t in tasks.values() if t.get('status') == 'queued')
    with stats_lock:
        s = dict(stats)
    return {
        'queue_sizes': {lvl: priority_queues[lvl].qsize() for lvl in PRIORITY_LEVELS},
        'total_queue_size': total_queue_size(),
        'red_min_threshold': RED_MIN_THRESH,
        'red_max_threshold': RED_MAX_THRESH,
        'current_drop_probability': round(calculate_drop_probability(total_queue_size()), 3),
        'workers': worker_list,
        'total_workers': len(worker_list),
        'idle_workers':  sum(1 for w in worker_list if w['status'] == 'idle'),
        'busy_workers':  sum(1 for w in worker_list if w['status'] == 'busy'),
        'tasks_queued':     tasks_queued,
        'tasks_processing': tasks_processing,
        **s,
    }

# ---------------------------------------------------------------------------
# MODULE B – Live Dashboard HTML
# ---------------------------------------------------------------------------

DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Distributed Task System — Live Dashboard</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: 'Segoe UI', sans-serif; background: #0f1117; color: #e0e0e0; }
  header { background: #1a1d2e; padding: 16px 24px; display: flex; align-items: center; gap: 12px; border-bottom: 1px solid #2a2d3e; }
  header h1 { font-size: 1.3rem; color: #7c9eff; }
  .badge { font-size:.7rem; background:#7c9eff22; color:#7c9eff; border:1px solid #7c9eff44; border-radius:4px; padding:2px 8px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(160px, 1fr)); gap: 12px; padding: 20px 24px 0; }
  .card { background:#1a1d2e; border:1px solid #2a2d3e; border-radius:8px; padding:16px; }
  .card .label { font-size:.72rem; color:#888; text-transform:uppercase; letter-spacing:.05em; }
  .card .value { font-size:1.8rem; font-weight:700; margin-top:4px; }
  .green  { color:#4ade80; } .yellow { color:#facc15; }
  .red    { color:#f87171; } .blue   { color:#7c9eff; }
  .orange { color:#fb923c; }
  section { padding: 20px 24px; }
  h2 { font-size:.9rem; color:#888; text-transform:uppercase; letter-spacing:.08em; margin-bottom:10px; }
  table { width:100%; border-collapse:collapse; font-size:.82rem; }
  th { text-align:left; padding:6px 10px; color:#666; border-bottom:1px solid #2a2d3e; }
  td { padding:6px 10px; border-bottom:1px solid #1e2030; }
  tr:hover td { background:#1e2030; }
  .pill { display:inline-block; border-radius:20px; padding:2px 10px; font-size:.72rem; font-weight:600; }
  .pill-idle { background:#4ade8022; color:#4ade80; }
  .pill-busy { background:#facc1522; color:#facc15; }
  .pill-queued { background:#7c9eff22; color:#7c9eff; }
  .pill-processing { background:#fb923c22; color:#fb923c; }
  .pill-completed { background:#4ade8022; color:#4ade80; }
  .pill-failed { background:#f8717122; color:#f87171; }
  .pill-cancelled { background:#88888822; color:#aaa; }
  .bar-wrap { background:#2a2d3e; border-radius:4px; height:8px; overflow:hidden; margin-top:6px; }
  .bar-fill  { height:100%; border-radius:4px; transition: width .5s; }
  #log { background:#11131c; border:1px solid #2a2d3e; border-radius:8px; padding:12px; height:160px; overflow-y:auto; font-size:.75rem; font-family:monospace; color:#94a3b8; }
  #log p { margin:2px 0; }
  .ts { color:#4b5563; }
  footer { text-align:center; padding:16px; font-size:.72rem; color:#444; }
</style>
</head>
<body>
<header>
  <h1>⚡ Distributed Task System</h1>
  <span class="badge" id="conn-status">● Connecting…</span>
</header>

<div class="grid">
  <div class="card"><div class="label">Queue (High)</div><div class="value blue" id="q-high">—</div></div>
  <div class="card"><div class="label">Queue (Med)</div><div class="value yellow" id="q-medium">—</div></div>
  <div class="card"><div class="label">Queue (Low)</div><div class="value orange" id="q-low">—</div></div>
  <div class="card"><div class="label">Drop Prob</div><div class="value red" id="drop-prob">—</div></div>
  <div class="card"><div class="label">Workers</div><div class="value green" id="total-workers">—</div></div>
  <div class="card"><div class="label">Completed</div><div class="value green" id="completed">—</div></div>
  <div class="card"><div class="label">Failed</div><div class="value red" id="failed">—</div></div>
  <div class="card"><div class="label">Retried</div><div class="value yellow" id="retried">—</div></div>
</div>

<!-- RED congestion bar -->
<section>
  <h2>RED Queue Pressure</h2>
  <div style="display:flex;gap:6px;align-items:center;font-size:.78rem;">
    <span style="color:#666">0</span>
    <div style="flex:1">
      <div class="bar-wrap"><div class="bar-fill" id="red-bar" style="width:0%;background:#4ade80"></div></div>
    </div>
    <span style="color:#666" id="red-max">MAX</span>
  </div>
  <div style="font-size:.72rem;color:#555;margin-top:4px" id="red-label">—</div>
</section>

<section>
  <h2>Workers</h2>
  <table>
    <thead><tr><th>Worker ID</th><th>Status</th><th>Tags</th><th>Done</th><th>Failed</th><th>Last HB</th></tr></thead>
    <tbody id="workers-tbody"><tr><td colspan="6" style="color:#555">No workers connected</td></tr></tbody>
  </table>
</section>

<section>
  <h2>Recent Tasks</h2>
  <table>
    <thead><tr><th>Task ID</th><th>Priority</th><th>Type</th><th>Status</th><th>Worker</th><th>Duration</th></tr></thead>
    <tbody id="tasks-tbody"><tr><td colspan="6" style="color:#555">No tasks yet</td></tr></tbody>
  </table>
</section>

<section>
  <h2>Live Log</h2>
  <div id="log"></div>
</section>

<footer>JIIT CN&IoT Lab — Auto-refreshes every 2 s</footer>

<script>
const pill = s => `<span class="pill pill-${s}">${s}</span>`;
const fmt  = v => v == null ? '—' : v;

function addLog(msg) {
  const log = document.getElementById('log');
  const p   = document.createElement('p');
  const ts  = new Date().toLocaleTimeString();
  p.innerHTML = `<span class="ts">[${ts}]</span> ${msg}`;
  log.prepend(p);
  while (log.children.length > 80) log.removeChild(log.lastChild);
}

async function refresh() {
  try {
    const [sysRes, histRes] = await Promise.all([
      fetch('/status'),
      fetch('/history?limit=10')
    ]);
    const s = await sysRes.json();
    const h = await histRes.json();

    document.getElementById('conn-status').textContent = '● Live';
    document.getElementById('conn-status').style.color = '#4ade80';

    document.getElementById('q-high').textContent   = s.queue_sizes.high;
    document.getElementById('q-medium').textContent = s.queue_sizes.medium;
    document.getElementById('q-low').textContent    = s.queue_sizes.low;
    document.getElementById('drop-prob').textContent = (s.current_drop_probability * 100).toFixed(1) + '%';
    document.getElementById('total-workers').textContent = s.total_workers;
    document.getElementById('completed').textContent = s.total_completed;
    document.getElementById('failed').textContent    = s.total_failed;
    document.getElementById('retried').textContent   = s.total_retried;

    // RED bar
    const pct = Math.min(100, (s.total_queue_size / s.red_max_threshold) * 100);
    const bar = document.getElementById('red-bar');
    bar.style.width = pct + '%';
    bar.style.background = pct < 50 ? '#4ade80' : pct < 80 ? '#facc15' : '#f87171';
    document.getElementById('red-label').textContent =
      `Queue ${s.total_queue_size} / ${s.red_max_threshold}  |  drop_p = ${(s.current_drop_probability*100).toFixed(1)}%`;

    // Workers table
    const wb = document.getElementById('workers-tbody');
    if (s.workers.length === 0) {
      wb.innerHTML = '<tr><td colspan="6" style="color:#555">No workers connected</td></tr>';
    } else {
      wb.innerHTML = s.workers.map(w => `
        <tr>
          <td style="font-family:monospace;font-size:.72rem">${w.id.slice(-12)}</td>
          <td>${pill(w.status)}</td>
          <td>${(w.tags||[]).join(', ') || '—'}</td>
          <td class="green">${w.tasks_completed}</td>
          <td class="red">${w.tasks_failed}</td>
          <td style="color:#666">${w.last_heartbeat_age}s ago</td>
        </tr>`).join('');
    }

    // Recent tasks from /history
    const tb = document.getElementById('tasks-tbody');
    if (!h.history || h.history.length === 0) {
      tb.innerHTML = '<tr><td colspan="6" style="color:#555">No tasks yet</td></tr>';
    } else {
      tb.innerHTML = h.history.map(t => {
        const dur = (t.finished && t.started) ? ((t.finished - t.started).toFixed(1) + 's') : '—';
        const pri = t.priority || 'medium';
        const priColor = pri === 'high' ? 'blue' : pri === 'low' ? 'orange' : 'yellow';
        return `<tr>
          <td style="font-family:monospace">${t.task_id}</td>
          <td class="${priColor}">${pri}</td>
          <td>${t.type || '—'}</td>
          <td>${pill(t.status)}</td>
          <td style="font-family:monospace;font-size:.72rem">${(t.worker_id||'—').slice(-8)}</td>
          <td>${dur}</td>
        </tr>`;
      }).join('');
    }

    addLog(`Status: ${s.total_workers} workers | Q=${s.total_queue_size} | done=${s.total_completed} | failed=${s.total_failed}`);
  } catch(e) {
    document.getElementById('conn-status').textContent = '● Disconnected';
    document.getElementById('conn-status').style.color = '#f87171';
    addLog('⚠ Could not reach broker: ' + e.message);
  }
}

refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
"""

# ---------------------------------------------------------------------------
# HTTP Request Handler
# ---------------------------------------------------------------------------

class BrokerHTTPRequestHandler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):
        # Suppress default access logs (they're noisy); broker prints its own
        pass

    # ------------------------------------------------------------------ helpers
    def _send_json(self, code, data):
        body = json.dumps(data, default=str).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        length = int(self.headers.get('Content-Length', 0))
        return self.rfile.read(length)

    # ------------------------------------------------------------------ GET
    def do_GET(self):
        parsed = urlparse(self.path)
        path   = parsed.path
        qs     = parse_qs(parsed.query)

        # MODULE B — Dashboard
        if path == '/' or path == '/dashboard':
            body = DASHBOARD_HTML.encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path == '/status':
            self._send_json(200, get_system_status())
            return

        if path.startswith('/task/'):
            task_id = path.split('/')[-1]
            with tasks_lock:
                info = tasks.get(task_id)
            if info:
                self._send_json(200, info)
            else:
                self._send_json(404, {'error': 'Task not found'})
            return

        # MODULE C — Task history
        if path == '/history':
            limit = int(qs.get('limit', [50])[0])
            with tasks_lock:
                hist = list(task_history)[-limit:]
            self._send_json(200, {'history': list(reversed(hist)), 'count': len(hist)})
            return

        # Workers detail
        if path == '/workers':
            with worker_lock:
                data = {
                    wid: {k: v for k, v in info.items() if k != 'tcp_conn'}
                    for wid, info in workers.items()
                }
            self._send_json(200, data)
            return

        self._send_json(404, {'error': 'Not found'})

    # ------------------------------------------------------------------ POST
    def do_POST(self):
        parsed = urlparse(self.path)
        path   = parsed.path

        # ---- Task submission (priority-aware) --------------------------------
        if path == '/submit':
            try:
                raw  = self._read_body()
                data = json.loads(raw.decode('utf-8'))
            except (json.JSONDecodeError, UnicodeDecodeError):
                self._send_json(400, {'error': 'Invalid JSON'})
                return

            # RED check
            qsize    = total_queue_size()
            drop_p   = calculate_drop_probability(qsize)
            if random.random() < drop_p:
                with stats_lock:
                    stats['total_rejected'] += 1
                print(f"[RED] Task rejected. Q={qsize}, p={drop_p:.2f}")
                self._send_json(429, {
                    'status':  'rejected',
                    'reason':  'Broker overloaded (RED)',
                    'queue_size': qsize,
                    'drop_prob': round(drop_p, 3),
                })
                return

            task_id              = get_next_task_id()
            priority             = data.get('priority', 'medium')
            if priority not in PRIORITY_MAP:
                priority = 'medium'

            task_record = {
                'task_id':   task_id,
                'type':      data.get('type', 'generic'),
                'duration':  data.get('duration', random.randint(1, 5)),
                'params':    data.get('params', {}),
                'priority':  priority,
                'status':    'queued',
                'submitted': time.time(),
                'started':   None,
                'finished':  None,
                'result':    None,
                'worker_id': None,
                'retries':   0,
                # MODULE D – optional tag requirement
                'required_tag': data.get('required_tag', None),
            }

            with tasks_lock:
                tasks[task_id] = task_record
            enqueue_task(task_record)

            with stats_lock:
                stats['total_submitted'] += 1

            print(f"[Queue] Task {task_id} (priority={priority}) enqueued. Q={total_queue_size()}")
            self._send_json(201, {'status': 'queued', 'task_id': task_id, 'priority': priority})
            return

        # MODULE C — Cancel a task
        if path.startswith('/cancel/'):
            task_id = path.split('/')[-1]
            with tasks_lock:
                t = tasks.get(task_id)
                if not t:
                    self._send_json(404, {'error': 'Task not found'})
                    return
                if t['status'] not in ('queued',):
                    self._send_json(409, {'error': f"Cannot cancel task in status '{t['status']}'"})
                    return
                t['status'] = 'cancelled'
                task_history.append(dict(t))
            with stats_lock:
                stats['total_cancelled'] += 1
            print(f"[Cancel] Task {task_id} cancelled.")
            self._send_json(200, {'status': 'cancelled', 'task_id': task_id})
            return

        # MODULE C — Retry a failed task
        if path.startswith('/retry/'):
            task_id = path.split('/')[-1]
            with tasks_lock:
                t = tasks.get(task_id)
                if not t:
                    self._send_json(404, {'error': 'Task not found'})
                    return
                if t['status'] not in ('failed', 'cancelled'):
                    self._send_json(409, {'error': f"Cannot retry task in status '{t['status']}'"})
                    return
                t['status']    = 'queued'
                t['retries']  += 1
                t['result']    = None
                t['worker_id'] = None
                t['started']   = None
                t['finished']  = None
            enqueue_task(t)
            with stats_lock:
                stats['total_retried'] += 1
            print(f"[Retry] Task {task_id} re-queued (retry #{t['retries']}).")
            self._send_json(200, {'status': 'requeued', 'task_id': task_id, 'retries': t['retries']})
            return

        self._send_json(404, {'error': 'Not found'})

# ---------------------------------------------------------------------------
# TCP Worker Handler
# ---------------------------------------------------------------------------

def handle_worker_tcp(conn, addr):
    worker_id = None
    print(f"[TCP] New connection from worker at {addr}")
    try:
        # Registration
        data = conn.recv(1024)
        if not data:
            raise ConnectionError("Worker disconnected before registration")
        msg = json.loads(data.decode('utf-8'))
        if msg.get('type') != 'register':
            raise ValueError("Expected register message")

        worker_id = msg.get('worker_id')
        if not worker_id:
            raise ValueError("Missing worker_id in register message")

        # MODULE D – workers can announce capability tags
        tags = msg.get('tags', [])

        with worker_lock:
            workers[worker_id] = {
                'address':         addr,
                'tcp_conn':        conn,
                'status':          'idle',
                'last_heartbeat':  time.time(),
                'tags':            tags,
                'tasks_completed': 0,
                'tasks_failed':    0,
            }
        print(f"[TCP] Worker {worker_id} registered from {addr} (tags={tags})")
        conn.sendall(json.dumps({'status': 'registered'}).encode('utf-8'))

        # Receive results
        while True:
            data = conn.recv(4096)
            if not data:
                print(f"[TCP] Worker {worker_id} disconnected.")
                break
            try:
                result = json.loads(data.decode('utf-8'))
                if result.get('type') == 'task_result':
                    _handle_task_result(result, worker_id)
                else:
                    print(f"[TCP] Unknown message type from {worker_id}: {result.get('type')}")
            except json.JSONDecodeError:
                print(f"[TCP] Bad JSON from {worker_id}")
            except Exception as e:
                print(f"[TCP] Error processing result from {worker_id}: {e}")

    except (ConnectionResetError, ConnectionAbortedError, ConnectionError) as e:
        print(f"[TCP] Connection error with {worker_id or addr}: {e}")
    except Exception as e:
        print(f"[TCP] Unexpected error with {worker_id or addr}: {e}")
    finally:
        _cleanup_worker(worker_id, conn)


def _handle_task_result(result, worker_id):
    task_id     = result.get('task_id')
    task_status = result.get('status', 'completed')
    task_result = result.get('result')
    print(f"[TCP] Result for {task_id} from {worker_id}: {task_status}")

    with tasks_lock:
        if task_id in tasks:
            t = tasks[task_id]
            t['status']   = task_status
            t['result']   = task_result
            t['finished'] = time.time()
            # Move to history
            task_history.append(dict(t))
        else:
            print(f"[TCP] Result for unknown task {task_id}")

    with worker_lock:
        if worker_id in workers:
            workers[worker_id]['status'] = 'idle'
            if task_status == 'completed':
                workers[worker_id]['tasks_completed'] += 1
            else:
                workers[worker_id]['tasks_failed'] += 1

    with stats_lock:
        if task_status == 'completed':
            stats['total_completed'] += 1
        else:
            stats['total_failed'] += 1


def _cleanup_worker(worker_id, conn):
    if worker_id:
        with worker_lock:
            if worker_id in workers:
                with tasks_lock:
                    for tid, t in tasks.items():
                        if t.get('worker_id') == worker_id and t.get('status') == 'processing':
                            print(f"[Cleanup] Re-queuing task {tid} (worker {worker_id} gone)")
                            t['status']    = 'queued'
                            t['worker_id'] = None
                            enqueue_task(t)
                del workers[worker_id]
                print(f"[TCP] Worker {worker_id} removed.")
    try:
        conn.close()
    except Exception:
        pass

# ---------------------------------------------------------------------------
# UDP Heartbeat Listener
# ---------------------------------------------------------------------------

def udp_heartbeat_listener():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind((HOST, UDP_PORT))
        print(f"[UDP] Heartbeat listener on port {UDP_PORT}")
        while True:
            try:
                data, addr = sock.recvfrom(1024)
                msg = json.loads(data.decode('utf-8'))
                wid = msg.get('worker_id')
                if wid:
                    with worker_lock:
                        if wid in workers:
                            workers[wid]['last_heartbeat'] = time.time()
            except json.JSONDecodeError:
                pass
            except Exception as e:
                print(f"[UDP] Error: {e}")
    except OSError as e:
        print(f"[UDP] Could not bind port {UDP_PORT}: {e}")
    finally:
        sock.close()

# ---------------------------------------------------------------------------
# MODULE D – Least-Busy / Tag-Aware Task Dispatcher
# ---------------------------------------------------------------------------

def task_dispatcher():
    """
    MODULE D: Picks the best idle worker for each task.
    Selection criteria (in order):
      1. Worker must have required_tag if task specifies one.
      2. Among eligible workers, pick the one with fewest tasks_completed
         (acts as a proxy for least-busy / least-loaded, ensuring work is
         spread across workers that have done the most work already —
         alternate interpretation: pick least recently assigned).
    Falls back to any idle worker if no tagged worker is found.
    """
    print("[Dispatcher] Task dispatcher started (Least-Busy + Tag-Aware).")
    while True:
        try:
            with worker_lock:
                idle = {wid: info for wid, info in workers.items()
                        if info.get('status') == 'idle' and info.get('tcp_conn')}

            if not idle:
                time.sleep(1)
                continue

            try:
                task_data = dequeue_task_nowait()
            except queue.Empty:
                time.sleep(0.3)
                continue

            task_id      = task_data.get('task_id')
            required_tag = task_data.get('required_tag')

            # Check task hasn't been cancelled
            with tasks_lock:
                t = tasks.get(task_id)
                if t and t.get('status') == 'cancelled':
                    print(f"[Dispatcher] Skipping cancelled task {task_id}")
                    continue

            # Find best worker
            candidates = dict(idle)
            if required_tag:
                tagged = {wid: info for wid, info in candidates.items()
                          if required_tag in info.get('tags', [])}
                if tagged:
                    candidates = tagged
                else:
                    print(f"[Dispatcher] No tagged worker for '{required_tag}', using any idle.")

            # Least-busy: lowest tasks_completed (work distribution)
            # Tie-break: most recently seen heartbeat (freshest worker)
            best_wid  = min(candidates, key=lambda w: (
                candidates[w].get('tasks_completed', 0),
                -candidates[w].get('last_heartbeat', 0),
            ))
            best_conn = candidates[best_wid]['tcp_conn']

            print(f"[Dispatcher] Assigning {task_id} (pri={task_data.get('priority')}) → {best_wid}")

            # Reserve worker
            with worker_lock:
                if best_wid not in workers or workers[best_wid]['status'] != 'idle':
                    print(f"[Dispatcher] Worker {best_wid} became unavailable, re-queuing {task_id}.")
                    enqueue_task(task_data)
                    continue
                workers[best_wid]['status'] = 'busy'

            with tasks_lock:
                if task_id in tasks:
                    tasks[task_id]['status']    = 'processing'
                    tasks[task_id]['worker_id'] = best_wid
                    tasks[task_id]['started']   = time.time()
                else:
                    with worker_lock:
                        if best_wid in workers:
                            workers[best_wid]['status'] = 'idle'
                    continue

            # Send task
            try:
                msg = json.dumps({'type': 'execute_task', 'task_data': task_data})
                best_conn.sendall(msg.encode('utf-8'))
            except Exception as e:
                print(f"[Dispatcher] Send failed for {task_id}: {e}. Re-queuing.")
                with tasks_lock:
                    if task_id in tasks:
                        tasks[task_id]['status']    = 'queued'
                        tasks[task_id]['worker_id'] = None
                        tasks[task_id]['started']   = None
                enqueue_task(task_data)
                with worker_lock:
                    if best_wid in workers:
                        workers[best_wid]['status'] = 'idle'

        except Exception as e:
            print(f"[Dispatcher] Unexpected error: {e}")
            time.sleep(3)

# ---------------------------------------------------------------------------
# Worker Timeout Checker
# ---------------------------------------------------------------------------

def worker_timeout_checker():
    print("[Timeout Checker] Started.")
    while True:
        time.sleep(HEARTBEAT_TIMEOUT / 2)
        now = time.time()
        dead = []
        try:
            with worker_lock:
                for wid, info in workers.items():
                    if now - info.get('last_heartbeat', 0) > HEARTBEAT_TIMEOUT:
                        print(f"[Timeout] Worker {wid} timed out ({now - info['last_heartbeat']:.1f}s ago).")
                        dead.append(wid)

            for wid in dead:
                conn = None
                with worker_lock:
                    if wid in workers:
                        conn = workers[wid].get('tcp_conn')
                        del workers[wid]
                if conn:
                    try: conn.close()
                    except Exception: pass
                with tasks_lock:
                    requeue = []
                    for tid, t in tasks.items():
                        if t.get('worker_id') == wid and t.get('status') == 'processing':
                            print(f"[Timeout] Re-queuing {tid}")
                            t['status']    = 'queued'
                            t['worker_id'] = None
                            requeue.append(t)
                for t in requeue:
                    enqueue_task(t)
        except Exception as e:
            print(f"[Timeout] Error: {e}")

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    # HTTP
    try:
        http_server = HTTPServer((HOST, HTTP_PORT), BrokerHTTPRequestHandler)
        threading.Thread(target=http_server.serve_forever, daemon=True).start()
        print(f"[HTTP] Server on port {HTTP_PORT}  →  Dashboard: http://127.0.0.1:{HTTP_PORT}/")
    except OSError as e:
        print(f"[HTTP] Failed to start on port {HTTP_PORT}: {e}")
        sys.exit(1)

    # UDP heartbeats
    threading.Thread(target=udp_heartbeat_listener, daemon=True).start()

    # Dispatcher
    threading.Thread(target=task_dispatcher, daemon=True).start()

    # Timeout checker
    threading.Thread(target=worker_timeout_checker, daemon=True).start()

    # TCP Worker listener (blocking, main thread)
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        tcp_sock.bind((HOST, TCP_PORT))
        tcp_sock.listen(10)
        print(f"[TCP] Worker listener on port {TCP_PORT}")
        while True:
            try:
                conn, addr = tcp_sock.accept()
                threading.Thread(target=handle_worker_tcp, args=(conn, addr), daemon=True).start()
            except Exception as e:
                print(f"[TCP] Accept error: {e}")
    except OSError as e:
        print(f"[TCP] Bind error on port {TCP_PORT}: {e}")
    except KeyboardInterrupt:
        print("\n[Broker] Shutting down…")
    finally:
        tcp_sock.close()
        print("[Broker] Exited.")


if __name__ == '__main__':
    main()
