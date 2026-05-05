# worker.py  — Enhanced Version
# New Features:
#   MODULE D: Worker capability tags (announces specialization to broker)
#   MODULE D: Concurrent task execution via thread pool

import socket
import threading
import json
import time
import uuid
import sys
import random
import argparse
from concurrent.futures import ThreadPoolExecutor

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BROKER_HOST        = '127.0.0.1'
BROKER_TCP_PORT    = 8001
BROKER_UDP_PORT    = 8002
HEARTBEAT_INTERVAL = 10   # seconds

# MODULE D – Tags advertise what this worker can handle.
# Pass --tags gpu,ml on command line to customise.
DEFAULT_TAGS = []

# How many tasks can run in parallel on this worker
MAX_CONCURRENT_TASKS = 3

WORKER_ID   = f"worker_{uuid.uuid4()}"

# ---------------------------------------------------------------------------
# Global state
# ---------------------------------------------------------------------------
tcp_socket       = None
udp_socket       = None
broker_udp_addr  = (BROKER_HOST, BROKER_UDP_PORT)
stop_event       = threading.Event()
active_tasks     = 0
active_tasks_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Task execution
# ---------------------------------------------------------------------------

def execute_task(task_data):
    """Simulates executing a task; returns result dict."""
    global active_tasks
    task_id   = task_data.get('task_id', 'unknown')
    task_type = task_data.get('type',    'generic')
    duration  = task_data.get('duration', 1)
    params    = task_data.get('params', {})
    priority  = task_data.get('priority', 'medium')

    with active_tasks_lock:
        active_tasks += 1

    print(f"[Worker {WORKER_ID[-8:]}] ▶ {task_id} (type={task_type}, pri={priority}, dur={duration}s)")

    result_status  = 'completed'
    result_payload = None
    try:
        # Simulate real computation time
        time.sleep(duration)

        # 5% simulated failure rate
        if random.random() < 0.05:
            raise RuntimeError("Simulated task failure")

        result_payload = {
            'message': f"Task {task_id} completed",
            'worker':  WORKER_ID,
            'input':   params,
        }
        print(f"[Worker {WORKER_ID[-8:]}] ✓ {task_id} done")

    except Exception as e:
        print(f"[Worker {WORKER_ID[-8:]}] ✗ {task_id} FAILED: {e}")
        result_status  = 'failed'
        result_payload = str(e)
    finally:
        with active_tasks_lock:
            active_tasks -= 1

    return {
        'type':      'task_result',
        'task_id':   task_id,
        'status':    result_status,
        'result':    result_payload,
        'worker_id': WORKER_ID,
    }

# ---------------------------------------------------------------------------
# UDP Heartbeat
# ---------------------------------------------------------------------------

def send_heartbeats():
    global udp_socket
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"[Worker {WORKER_ID[-8:]}] Heartbeat thread started (interval={HEARTBEAT_INTERVAL}s)")
    while not stop_event.is_set():
        try:
            with active_tasks_lock:
                busy = active_tasks > 0
            msg = json.dumps({
                'worker_id': WORKER_ID,
                'status':    'busy' if busy else 'idle',
            })
            udp_socket.sendto(msg.encode('utf-8'), broker_udp_addr)
        except Exception as e:
            print(f"[Worker] Heartbeat error: {e}")
        stop_event.wait(HEARTBEAT_INTERVAL)
    udp_socket.close()
    print(f"[Worker {WORKER_ID[-8:]}] Heartbeat thread stopped.")

# ---------------------------------------------------------------------------
# TCP Communication
# ---------------------------------------------------------------------------

def handle_tcp_communication(tags):
    global tcp_socket
    # Thread pool allows concurrent task execution on this worker
    executor = ThreadPoolExecutor(max_workers=MAX_CONCURRENT_TASKS)

    while not stop_event.is_set():
        try:
            print(f"[Worker {WORKER_ID[-8:]}] Connecting to broker {BROKER_HOST}:{BROKER_TCP_PORT}…")
            tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            tcp_socket.connect((BROKER_HOST, BROKER_TCP_PORT))
            print(f"[Worker {WORKER_ID[-8:]}] Connected.")

            # MODULE D – include tags in registration
            reg = json.dumps({'type': 'register', 'worker_id': WORKER_ID, 'tags': tags})
            tcp_socket.sendall(reg.encode('utf-8'))
            print(f"[Worker {WORKER_ID[-8:]}] Registration sent (tags={tags}).")

            resp_data = tcp_socket.recv(1024)
            if not resp_data:
                raise ConnectionError("Broker disconnected during registration")
            resp = json.loads(resp_data.decode('utf-8'))
            if resp.get('status') != 'registered':
                raise ConnectionError(f"Registration rejected: {resp}")
            print(f"[Worker {WORKER_ID[-8:]}] Registered ✓")

            print(f"[Worker {WORKER_ID[-8:]}] Waiting for tasks…")
            while not stop_event.is_set():
                data = tcp_socket.recv(4096)
                if not data:
                    print(f"[Worker {WORKER_ID[-8:]}] Broker disconnected.")
                    break

                try:
                    msg = json.loads(data.decode('utf-8'))
                    if msg.get('type') == 'execute_task':
                        task_data = msg.get('task_data')
                        if not task_data:
                            print("[Worker] Received execute_task with no task_data!")
                            continue

                        # Run in thread pool (non-blocking for concurrent tasks)
                        def run_and_send(td, sock):
                            result = execute_task(td)
                            try:
                                sock.sendall(json.dumps(result).encode('utf-8'))
                            except Exception as e:
                                print(f"[Worker] Failed to send result: {e}")

                        executor.submit(run_and_send, task_data, tcp_socket)
                    else:
                        print(f"[Worker] Unknown message type: {msg.get('type')}")

                except json.JSONDecodeError:
                    print("[Worker] Bad JSON from broker")
                except Exception as e:
                    print(f"[Worker] Error: {e}")

        except socket.error as e:
            print(f"[Worker] TCP error: {e}. Retrying in 10s…")
        except Exception as e:
            print(f"[Worker] Unexpected error: {e}. Retrying in 10s…")
        finally:
            if tcp_socket:
                try: tcp_socket.close()
                except Exception: pass
                tcp_socket = None

        if not stop_event.is_set():
            time.sleep(10)

    executor.shutdown(wait=False)
    print(f"[Worker {WORKER_ID[-8:]}] TCP handler stopped.")

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(broker_host, tags):
    global BROKER_HOST, broker_udp_addr
    BROKER_HOST     = broker_host
    broker_udp_addr = (BROKER_HOST, BROKER_UDP_PORT)

    print(f"--- Worker {WORKER_ID} Starting ---")
    print(f"Broker: {BROKER_HOST}:{BROKER_TCP_PORT}  |  Tags: {tags or 'none'}")
    print(f"Max concurrent tasks: {MAX_CONCURRENT_TASKS}")

    hb_thread  = threading.Thread(target=send_heartbeats, daemon=True)
    tcp_thread = threading.Thread(target=handle_tcp_communication, args=(tags,), daemon=True)

    hb_thread.start()
    tcp_thread.start()

    try:
        while tcp_thread.is_alive():
            time.sleep(1)
    except KeyboardInterrupt:
        print(f"\n[Worker {WORKER_ID[-8:]}] Shutdown signal received.")
        stop_event.set()

    print(f"[Worker {WORKER_ID[-8:]}] Waiting for threads to stop…")
    hb_thread.join(timeout=5)
    tcp_thread.join(timeout=5)
    print(f"[Worker {WORKER_ID[-8:]}] Exited.")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Worker node for Distributed Task Processing System.')
    parser.add_argument('--host', type=str, default='127.0.0.1', help='Broker IP address.')
    parser.add_argument('--tags', type=str, default='',
                        help='Comma-separated capability tags, e.g. "gpu,ml,vision".')
    args   = parser.parse_args()
    tags   = [t.strip() for t in args.tags.split(',') if t.strip()]
    main(args.host, tags)
