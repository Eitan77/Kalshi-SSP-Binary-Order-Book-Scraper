"""Watch the local recorder, restart crashes/hangs, and preserve recovery boundaries."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from kalshi_recorder_health import WorkerLock, atomic_json

DEFAULT_OUTPUT = Path(__file__).resolve().parents[1] / "live" / "kalshi_ssp"


def read_health(output):
    try:
        return json.loads((output / "recorder_health.json").read_text())
    except (OSError, ValueError):
        return {}


def stale_child(health, pid, elapsed, stale_seconds):
    # Startup includes credential verification and REST discovery; allow a grace period.
    if elapsed < stale_seconds:
        return False
    return health.get("worker_pid") != pid or (time.time_ns()-health.get("heartbeat_ns", 0))/1e9 > stale_seconds


class HealthWatch:
    """A transient status-read failure must not stop a healthy recorder."""
    def __init__(self):
        self.last_health = {}
        self.failures = 0

    def unresponsive(self, health, pid, elapsed, stale_seconds):
        if health.get("worker_pid") == pid and health.get("heartbeat_ns"):
            self.last_health = health
        candidate = self.last_health if self.last_health.get("worker_pid") == pid else health
        self.failures = self.failures+1 if stale_child(candidate, pid, elapsed, stale_seconds) else 0
        return self.failures >= 3


def supervise(output, child_args, stale_seconds=45):
    output.mkdir(parents=True, exist_ok=True)
    lock = WorkerLock(output / "supervisor.lock")
    stop = output / "supervisor.stop"
    stop.unlink(missing_ok=True)  # An explicit fresh launch resumes a previously stopped supervisor.
    child_stop = output / "recorder.stop"
    worker, stdout, stderr = None, None, None
    restarts, backoff = 0, 1

    def event(kind, **data):
        with (output / "supervisor_events.jsonl").open("a", encoding="utf-8") as file:
            file.write(json.dumps({"event": kind, "recv_ns": time.time_ns(),
                                   "supervisor_pid": os.getpid(), **data})+"\n")
            file.flush()
            os.fsync(file.fileno())

    def status(state):
        atomic_json(output / "supervisor_status.json", {"pid": os.getpid(),
                    "worker_pid": worker.pid if worker else None, "state": state,
                    "heartbeat_ns": time.time_ns(), "restarts": restarts})

    def stop_worker():
        if worker and worker.poll() is None:
            child_stop.touch()
            try:
                worker.wait(timeout=15)
            except subprocess.TimeoutExpired:
                event("forced_termination", worker_pid=worker.pid,
                      conservative_uncertain_since_ns=read_health(output).get("last_durable_recv_ns"))
                worker.terminate()
                worker.wait(timeout=10)

    try:
        event("supervisor_start")
        while not stop.exists():
            child_stop.unlink(missing_ok=True)
            token = str(time.time_ns())
            stdout_path, stderr_path = output / f"{token}.stdout.log", output / f"{token}.stderr.log"
            stdout = stdout_path.open("a", encoding="utf-8")
            stderr = stderr_path.open("a", encoding="utf-8")
            command = [sys.executable, "-u", str(Path(__file__).with_name("kalshi_orderbook_recorder.py")),
                       "--output", str(output), *child_args]
            worker = subprocess.Popen(command, cwd=Path(__file__).resolve().parents[1],
                                      stdout=stdout, stderr=stderr,
                                      creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
            started = time.monotonic()
            watch = HealthWatch()
            atomic_json(output / "recorder_process.json", {"pid": worker.pid, "supervisor_pid": os.getpid(),
                        "started_ns": time.time_ns(), "stdout": str(stdout_path), "stderr": str(stderr_path)})
            event("worker_start", worker_pid=worker.pid, previous_health=read_health(output))
            while worker.poll() is None and not stop.exists():
                status("running")
                observed_health = read_health(output)
                if watch.unresponsive(observed_health, worker.pid, time.monotonic()-started, stale_seconds):
                    event("worker_unresponsive", worker_pid=worker.pid, previous_health=watch.last_health,
                          consecutive_failed_checks=watch.failures)
                    stop_worker()
                    break
                time.sleep(2)
            if stop.exists():
                break
            health = read_health(output)
            event("worker_exit", worker_pid=worker.pid, returncode=worker.poll(),
                  conservative_uncertain_since_ns=health.get("last_durable_recv_ns"),
                  previous_session=health.get("session"))
            stdout.close()
            stderr.close()
            restarts += 1
            if time.monotonic()-started > 60:
                backoff = 1
            status("restarting")
            until = time.monotonic()+backoff
            while time.monotonic()<until and not stop.exists():
                time.sleep(.25)
            backoff = min(backoff*2, 60)
    except KeyboardInterrupt:
        pass
    finally:
        stop_worker()
        if stdout: stdout.close()
        if stderr: stderr.close()
        event("supervisor_stop")
        status("stopped")
        lock.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--stale-seconds", type=float, default=45)
    parser.add_argument("--stop", action="store_true", help="Request a graceful supervisor and recorder stop")
    args, child_args = parser.parse_known_args()
    if args.output is None:
        args.output = (DEFAULT_OUTPUT.with_name("kalshi_updown_15m")
                       if "--updown-15m" in child_args else DEFAULT_OUTPUT)
    if args.stale_seconds < 10:
        parser.error("stale-seconds must be at least 10")
    if args.stop:
        args.output.mkdir(parents=True, exist_ok=True)
        (args.output / "supervisor.stop").touch()
        print("Stop requested; recorder will flush and close its files.")
    else:
        supervise(args.output.resolve(), child_args, args.stale_seconds)
