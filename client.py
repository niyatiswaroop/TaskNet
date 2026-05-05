# client.py  — Enhanced Version
# New Features:
#   MODULE A: --priority flag for task submission
#   MODULE C: cancel, retry, history actions
#   MODULE D: --required-tag flag to target specific workers

import requests
import json
import time
import random
import argparse

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BROKER_URL = 'http://127.0.0.1:8000'

# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------

def submit_task(broker_url, task_type='generic', duration=None, params=None,
                priority='medium', required_tag=None):
    """Submit a task with optional priority and worker tag requirement."""
    if duration is None:
        duration = random.randint(1, 8)
    if params is None:
        params = {'value': random.randint(1, 100)}

    payload = {
        'type':     task_type,
        'duration': duration,
        'params':   params,
        'priority': priority,          # MODULE A
    }
    if required_tag:
        payload['required_tag'] = required_tag   # MODULE D

    print(f"Submitting ({priority}): {payload}")
    try:
        r = requests.post(f"{broker_url}/submit", json=payload, timeout=10)
        r.raise_for_status()
        data = r.json()
        print(f"  → {r.status_code}: {data}")
        return data.get('task_id')
    except requests.exceptions.HTTPError as e:
        print(f"  → HTTP {e.response.status_code}: {e.response.json()}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"  → Error: {e}")
        return None


def get_task_status(broker_url, task_id):
    """Query a single task."""
    print(f"Status for {task_id}…")
    try:
        r = requests.get(f"{broker_url}/task/{task_id}", timeout=5)
        r.raise_for_status()
        data = r.json()
        print(json.dumps(data, indent=2))
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return None


def get_system_status(broker_url):
    """Query overall broker status."""
    print("System status…")
    try:
        r = requests.get(f"{broker_url}/status", timeout=5)
        r.raise_for_status()
        data = r.json()
        print(json.dumps(data, indent=2))
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return None


def cancel_task(broker_url, task_id):
    """MODULE C – Cancel a queued task."""
    print(f"Cancelling {task_id}…")
    try:
        r = requests.post(f"{broker_url}/cancel/{task_id}", timeout=5)
        data = r.json()
        print(f"  → {r.status_code}: {data}")
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return None


def retry_task(broker_url, task_id):
    """MODULE C – Retry a failed or cancelled task."""
    print(f"Retrying {task_id}…")
    try:
        r = requests.post(f"{broker_url}/retry/{task_id}", timeout=5)
        data = r.json()
        print(f"  → {r.status_code}: {data}")
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return None


def get_history(broker_url, limit=20):
    """MODULE C – Retrieve finished task history."""
    print(f"Task history (last {limit})…")
    try:
        r = requests.get(f"{broker_url}/history", params={'limit': limit}, timeout=5)
        r.raise_for_status()
        data = r.json()
        history = data.get('history', [])
        print(f"{'Task ID':<12} {'Priority':<10} {'Status':<12} {'Worker':<14} {'Duration':>8}")
        print("─" * 60)
        for t in history:
            dur = '—'
            if t.get('started') and t.get('finished'):
                dur = f"{t['finished'] - t['started']:.1f}s"
            wid = (t.get('worker_id') or '—')[-8:]
            print(f"{t['task_id']:<12} {t.get('priority','—'):<10} {t.get('status','—'):<12} {wid:<14} {dur:>8}")
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return None


def get_workers(broker_url):
    """List all connected workers with their tags and stats."""
    print("Workers…")
    try:
        r = requests.get(f"{broker_url}/workers", timeout=5)
        r.raise_for_status()
        data = r.json()
        print(json.dumps(data, indent=2))
        return data
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}")
        return None

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

PRIORITIES = ['high', 'medium', 'low']

if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description='Client for Distributed Task Processing System.')
    parser.add_argument('--url', default=BROKER_URL)
    parser.add_argument('--action', default='submit',
        choices=['submit', 'status', 'system', 'loop', 'cancel', 'retry', 'history', 'workers'],
        help=(
            'submit     – submit task(s)\n'
            'status     – check a task (needs --task-id)\n'
            'system     – broker status\n'
            'loop       – continuous load test\n'
            'cancel     – cancel a queued task (needs --task-id)\n'
            'retry      – retry a failed/cancelled task (needs --task-id)\n'
            'history    – show finished task history\n'
            'workers    – list connected workers'
        )
    )
    parser.add_argument('--task-id',      type=str,   help='Task ID (for status/cancel/retry).')
    parser.add_argument('--count',        type=int,   default=1,   help='Number of tasks to submit.')
    parser.add_argument('--delay',        type=float, default=0.5, help='Delay between submissions (s).')
    parser.add_argument('--priority',     type=str,   default='medium',
                        choices=PRIORITIES, help='Task priority (default: medium).')
    parser.add_argument('--required-tag', type=str,   default=None,
                        help='MODULE D: Only assign to workers with this tag.')
    parser.add_argument('--limit',        type=int,   default=20,  help='History result limit.')
    args = parser.parse_args()

    url = args.url

    if args.action == 'submit':
        ids = []
        for i in range(args.count):
            print(f"\n--- Task {i+1}/{args.count} ---")
            tid = submit_task(url, priority=args.priority,
                              required_tag=args.required_tag)
            if tid:
                ids.append(tid)
            if i < args.count - 1:
                time.sleep(args.delay)
        if ids:
            print(f"\nSubmitted: {ids}")

    elif args.action == 'status':
        if not args.task_id:
            print("Error: --task-id required for status action.")
        else:
            get_task_status(url, args.task_id)

    elif args.action == 'system':
        get_system_status(url)

    elif args.action == 'cancel':
        if not args.task_id:
            print("Error: --task-id required for cancel action.")
        else:
            cancel_task(url, args.task_id)

    elif args.action == 'retry':
        if not args.task_id:
            print("Error: --task-id required for retry action.")
        else:
            retry_task(url, args.task_id)

    elif args.action == 'history':
        get_history(url, limit=args.limit)

    elif args.action == 'workers':
        get_workers(url)

    elif args.action == 'loop':
        print(f"--- Loop: {args.count} tasks, delay={args.delay}s ---")
        submitted = []
        priorities_cycle = PRIORITIES * (args.count // len(PRIORITIES) + 1)
        try:
            for i in range(args.count):
                print(f"\n--- Task {i+1}/{args.count} ---")
                # Cycle through priorities to demonstrate Module A
                pri = priorities_cycle[i % len(PRIORITIES)]
                tid = submit_task(url, duration=random.randint(1, 6),
                                  priority=pri, required_tag=args.required_tag)
                if tid:
                    submitted.append(tid)
                time.sleep(args.delay)

            print(f"\n--- Done submitting {len(submitted)} tasks ---")
            if submitted:
                print("\n--- Checking status after 15s… ---")
                time.sleep(15)
                get_system_status(url)
                print()
                get_history(url, limit=len(submitted))

        except KeyboardInterrupt:
            print("\nLoop interrupted.")

    print("\nClient finished.")
