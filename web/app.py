#!/usr/bin/env python3
"""SANAD dashboard - a small local web UI over the project's Makefile.

    python3 web/app.py                 # http://127.0.0.1:8000
    python3 web/app.py --port 8080

The page runs the targets that already exist in the repo Makefile
(up, run, test, bench, partitions, fault, logs, down) and reads the files the
pipeline writes (benchmarks/results.csv, results/partitions.csv,
results/fault_tolerance_summary.txt, docs/speedup.png). It contains no pipeline
code of its own: every button is a `make <target>` subprocess.
"""
from __future__ import annotations

import argparse
import csv
import os
import re
import shutil
import signal
import subprocess
import threading
import time
import uuid
from collections import defaultdict
from pathlib import Path

from flask import Flask, Response, jsonify, render_template, request, send_from_directory

REPO_ROOT = Path(__file__).resolve().parent.parent

BENCH_CSV = REPO_ROOT / "benchmarks" / "results.csv"
PARTITIONS_CSV = REPO_ROOT / "results" / "partitions.csv"
FAULT_TXT = REPO_ROOT / "results" / "fault_tolerance_summary.txt"
SPEEDUP_PNG = REPO_ROOT / "docs" / "speedup.png"
ARCH_IMAGE = REPO_ROOT / "docs" / "architecture.jpg"
CONTRIBUTIONS_MD = REPO_ROOT / "CONTRIBUTIONS.md"

JOB_TIMEOUT_SECONDS = 3 * 60 * 60  # hard cap so a stuck run cannot hang forever
HISTORY_KEEP = 12

TARGETS = [
    {
        "key": "up",
        "label": "Start cluster",
        "command": "make up",
        "group": "Cluster",
        "desc": "Builds the image and starts the Spark master + two workers.",
        "hint": "Spark UI on http://localhost:8081",
    },
    {
        "key": "run",
        "label": "Run pipeline",
        "command": "make run",
        "group": "Pipeline",
        "desc": "Serial scikit-learn baseline, then spark-submit on the distributed pipeline (data/sample).",
        "hint": "Cluster must be up.",
    },
    {
        "key": "test",
        "label": "Run tests",
        "command": "make test",
        "group": "Pipeline",
        "desc": "Correctness test and partition-statistics test inside the master container.",
        "hint": "Cluster must be up.",
    },
    {
        "key": "bench",
        "label": "Benchmarks",
        "command": "make bench",
        "group": "Experiments",
        "desc": "25/50/100% of the data x 1 and 2 workers x 3 runs, then the speedup plot.",
        "hint": "Long. Writes benchmarks/results.csv.",
        "options": True,
    },
    {
        "key": "partitions",
        "label": "Partition experiment",
        "command": "make partitions",
        "group": "Experiments",
        "desc": "repartition 2/4/8/16: one warm-up plus three measured runs per N, median reported.",
        "hint": "Long. Writes results/partitions.csv.",
    },
    {
        "key": "fault",
        "label": "Fault tolerance",
        "command": "make fault",
        "group": "Experiments",
        "desc": "SIGKILLs worker2 in the middle of a job and checks the evidence that it really died.",
        "hint": "Writes results/fault_tolerance_summary.txt.",
    },
    {
        "key": "logs",
        "label": "Cluster logs",
        "command": "make logs",
        "group": "Cluster",
        "desc": "docker compose logs -f: follows the containers until you press Stop.",
        "hint": "Streams until stopped.",
    },
    {
        "key": "down",
        "label": "Stop cluster",
        "command": "make down",
        "group": "Cluster",
        "desc": "docker compose down.",
    },
]
TARGET_BY_KEY = {t["key"]: t for t in TARGETS}

ENV_CHECK = {
    "key": "env",
    "label": "Check environment",
    "command": "make / docker / python3",
    "group": "Cluster",
    "desc": "Reports whether the tools the Makefile needs are installed, and whether the cluster is running.",
    "hint": "No side effects.",
}

DATA_DIR_RE = re.compile(r"^[A-Za-z0-9._/-]+$")

# The make binary. `make` by default; --make lets you point at a specific one.
MAKE_BIN = "make"


# --------------------------------------------------------------------------- jobs


class Job:
    def __init__(self, key: str, label: str, argv: list[str]):
        self.id = uuid.uuid4().hex[:12]
        self.key = key
        self.label = label
        self.argv = argv
        self.lines: list[str] = []
        self.lock = threading.Lock()
        self.status = "running"  # running | done | failed | stopped | timeout
        self.returncode: int | None = None
        self.started_at = time.time()
        self.finished_at: float | None = None
        self.proc: subprocess.Popen | None = None
        self.stopped_by_user = False

    def emit(self, line: str) -> None:
        with self.lock:
            self.lines.append(line)

    def read_from(self, index: int):
        with self.lock:
            return self.lines[index:], len(self.lines), self.status

    def finish(self, status: str, returncode: int | None) -> None:
        with self.lock:
            if self.status == "running":
                self.status = status
            self.returncode = returncode
            self.finished_at = time.time()

    def summary(self) -> dict:
        return {
            "id": self.id,
            "key": self.key,
            "label": self.label,
            "argv": self.argv,
            "status": self.status,
            "returncode": self.returncode,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "line_count": len(self.lines),
        }

    def kill(self) -> None:
        proc = self.proc
        if proc is None or proc.poll() is not None:
            return
        self.stopped_by_user = True
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            return
        for _ in range(30):
            if proc.poll() is not None:
                return
            time.sleep(0.1)
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass


class Manager:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.current: Job | None = None
        self.history: list[Job] = []

    def start(self, job: Job, runner) -> None:
        with self.lock:
            self.current = job
            self.history.insert(0, job)
            del self.history[HISTORY_KEEP:]
        thread = threading.Thread(target=runner, args=(job,), daemon=True)
        thread.start()

    def busy(self) -> Job | None:
        with self.lock:
            job = self.current
        if job is not None and job.status == "running":
            return job
        return None

    def get(self, job_id: str) -> Job | None:
        with self.lock:
            for job in self.history:
                if job.id == job_id:
                    return job
        return None


MANAGER = Manager()


def key_is_make(argv: list[str]) -> bool:
    return bool(argv) and argv[0] == MAKE_BIN


def _stream_process(job: Job, argv: list[str]) -> None:
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["FORCE_COLOR"] = "0"
    env.setdefault("TERM", "dumb")
    job.emit("$ " + " ".join(argv))
    job.emit("")
    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env=env,
            start_new_session=True,
        )
    except FileNotFoundError:
        if argv[0] == MAKE_BIN and key_is_make(argv):
            job.emit("[error] '%s' is not installed or not on PATH." % argv[0])
            job.emit("        The pipeline targets are run through the project Makefile.")
            job.emit("        Windows: use WSL or Git Bash, or install GNU make, then start the")
            job.emit("        dashboard with: python web/app.py --make C:\\path\\to\\make.exe")
            job.emit("        The commands to run by hand are listed in web/README.md.")
        else:
            job.emit("[error] could not start '%s' - is it installed and on PATH?" % argv[0])
        job.finish("failed", 127)
        return
    except OSError as exc:
        job.emit("[error] could not start '%s': %s" % (argv[0], exc))
        job.finish("failed", 126)
        return

    job.proc = proc

    def watchdog() -> None:
        deadline = job.started_at + JOB_TIMEOUT_SECONDS
        while proc.poll() is None:
            if time.time() > deadline:
                job.emit("[timeout] run exceeded %d h - stopping it." % (JOB_TIMEOUT_SECONDS // 3600))
                job.kill()
                return
            time.sleep(2)

    threading.Thread(target=watchdog, daemon=True).start()

    assert proc.stdout is not None
    for line in proc.stdout:
        job.emit(line.rstrip("\n"))
    returncode = proc.wait()

    if job.stopped_by_user:
        job.emit("")
        job.emit("[stopped] you stopped this run.")
        job.finish("stopped", returncode)
    elif returncode == 0:
        job.emit("")
        job.emit("[done] exit code 0.")
        job.finish("done", 0)
    else:
        job.emit("")
        job.emit("[failed] exit code %s." % returncode)
        job.finish("failed", returncode)


def _run_env_check(job: Job) -> None:
    checks = [
        ("make", ["make", "--version"], True),
        ("docker", ["docker", "--version"], True),
        ("docker compose", ["docker", "compose", "version"], True),
        ("python3", ["python3", "--version"], False),
    ]
    job.emit("$ environment check")
    job.emit("")
    missing_required = False
    for name, cmd, required in checks:
        if shutil.which(cmd[0]) is None:
            tag = "[missing]" if required else "[note]"
            job.emit("%s %s: '%s' is not on PATH%s" % (tag, name, cmd[0], " (required)" if required else ""))
            missing_required = missing_required or required
            continue
        try:
            result = subprocess.run(
                cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=60
            )
        except (OSError, subprocess.SubprocessError) as exc:
            job.emit("[error] %s: %s" % (name, exc))
            continue
        output = (result.stdout or result.stderr or "").strip().splitlines()
        job.emit("[ok] %s: %s" % (name, output[0] if output else "(no output)"))

    if shutil.which("docker") is not None:
        job.emit("")
        job.emit("$ docker compose ps")
        try:
            result = subprocess.run(
                ["docker", "compose", "ps"],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=60,
            )
            output = (result.stdout or result.stderr or "").strip().splitlines()
            for line in output[:12]:
                job.emit(line)
            if result.returncode != 0:
                job.emit("[note] docker compose ps failed - is Docker running?")
            elif not any("worker" in line or "master" in line for line in output):
                job.emit("[note] no cluster containers listed - click 'Start cluster' first.")
        except (OSError, subprocess.SubprocessError) as exc:
            job.emit("[error] docker compose ps: %s" % exc)

    job.emit("")
    if missing_required:
        job.emit("[done] environment is incomplete: install what is marked [missing] above.")
        job.emit("       Windows: the Makefile targets need GNU make - use WSL or Git Bash.")
        job.finish("warning", 1)
    else:
        job.emit("[done] every required tool is installed.")
        job.finish("done", 0)


def build_argv(key: str, payload: dict) -> list[str]:
    target = TARGET_BY_KEY[key]
    argv = [MAKE_BIN, key]
    if not target.get("options"):
        return argv

    data_dir = str(payload.get("data_dir") or "").strip()
    if data_dir:
        if (
            not DATA_DIR_RE.match(data_dir)
            or ".." in data_dir
            or data_dir.startswith("/")
            or data_dir.startswith("-")
        ):
            raise ValueError("data dir must be a relative path inside the repo, e.g. data/sample")
        argv.append("DATA_DIR=" + data_dir)

    workers = str(payload.get("workers") or "").strip()
    if workers:
        parts = workers.split()
        if not parts or any(not p.isdigit() or not 1 <= int(p) <= 16 for p in parts):
            raise ValueError('workers must be one or more numbers from 1 to 16, e.g. "1 2"')
        argv.append("WORKERS=" + " ".join(parts))

    runs = str(payload.get("runs") or "").strip()
    if runs:
        if not runs.isdigit() or not 1 <= int(runs) <= 20:
            raise ValueError("runs must be a number from 1 to 20")
        argv.append("RUNS=" + runs)

    return argv


# ------------------------------------------------------------------------ results


def _to_float(value) -> float | None:
    try:
        number = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    if number != number or number in (float("inf"), float("-inf")):
        return None
    return number


def _to_int(value) -> int | None:
    number = _to_float(value)
    if number is None or not float(number).is_integer():
        return None
    return int(number)


def _fmt_time(path: Path) -> str | None:
    try:
        return time.strftime("%Y-%m-%d %H:%M", time.localtime(path.stat().st_mtime))
    except OSError:
        return None


def _read_rows(path: Path):
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        rows = [raw for raw in reader if raw and any((v or "").strip() for v in raw.values())]
        return list(reader.fieldnames or []), rows


def load_benchmarks() -> dict:
    info = {
        "path": "benchmarks/results.csv",
        "exists": BENCH_CSV.exists(),
        "headers": [],
        "rows": 0,
        "skipped": 0,
        "groups": [],
        "modified": None,
        "message": "",
        "header_line": "",
    }
    if not info["exists"]:
        info["message"] = "benchmarks/results.csv does not exist yet, so no benchmark has been recorded."
        return info
    info["modified"] = _fmt_time(BENCH_CSV)
    try:
        headers, rows = _read_rows(BENCH_CSV)
    except (OSError, csv.Error) as exc:
        info["message"] = "Could not read benchmarks/results.csv: %s" % exc
        return info
    info["headers"] = headers
    info["header_line"] = ",".join(headers)
    info["rows"] = len(rows)
    if not rows:
        info["message"] = (
            "benchmarks/results.csv exists but holds only the header row, so no benchmark run "
            "has been recorded yet."
        )
        return info

    bucket = defaultdict(list)
    for raw in rows:
        data_pct = _to_float(raw.get("data_pct"))
        workers = _to_int(raw.get("workers"))
        time_s = _to_float(raw.get("time_s"))
        throughput = _to_float(raw.get("articles_per_sec"))
        if data_pct is None or workers is None or time_s is None or time_s <= 0:
            info["skipped"] += 1
            continue
        bucket[(data_pct, workers)].append((time_s, throughput))

    groups = []
    for (data_pct, workers), values in sorted(bucket.items()):
        times = [t for t, _ in values]
        throughputs = [p for _, p in values if p]
        groups.append(
            {
                "data_pct": data_pct,
                "workers": workers,
                "runs": len(values),
                "mean_time": sum(times) / len(times),
                "mean_tput": (sum(throughputs) / len(throughputs)) if throughputs else None,
            }
        )
    single = {g["data_pct"]: g["mean_time"] for g in groups if g["workers"] == 1}
    for group in groups:
        base = single.get(group["data_pct"])
        group["speedup"] = (base / group["mean_time"]) if base else None
        group["efficiency"] = (group["speedup"] / group["workers"]) if group["speedup"] else None
    info["groups"] = groups
    if info["skipped"]:
        info["message"] = "%d row(s) skipped: missing or invalid data_pct / workers / time_s." % info["skipped"]
    return info


def chart_payload(groups: list[dict]) -> list[dict]:
    by_pct = defaultdict(list)
    for group in groups:
        if group["speedup"] is not None:
            by_pct[group["data_pct"]].append(
                {"workers": group["workers"], "speedup": round(group["speedup"], 3)}
            )
    return [
        {"data_pct": pct, "points": sorted(points, key=lambda p: p["workers"])}
        for pct, points in sorted(by_pct.items())
    ]


def load_partitions() -> dict:
    info = {
        "path": "results/partitions.csv",
        "exists": PARTITIONS_CSV.exists(),
        "headers": [],
        "rows": [],
        "modified": None,
        "message": "",
    }
    if not info["exists"]:
        info["message"] = "results/partitions.csv does not exist yet, so no partition run has been recorded."
        return info
    info["modified"] = _fmt_time(PARTITIONS_CSV)
    try:
        headers, rows = _read_rows(PARTITIONS_CSV)
    except (OSError, csv.Error) as exc:
        info["message"] = "Could not read results/partitions.csv: %s" % exc
        return info
    info["headers"] = headers
    info["rows"] = [[(raw.get(h) or "") for h in headers] for raw in rows]
    if not info["rows"]:
        info["message"] = "results/partitions.csv exists but holds only the header row."
    return info


def load_fault() -> dict:
    info = {"path": "results/fault_tolerance_summary.txt", "exists": FAULT_TXT.exists(), "text": "", "modified": None}
    if not info["exists"]:
        return info
    info["modified"] = _fmt_time(FAULT_TXT)
    try:
        info["text"] = FAULT_TXT.read_text(encoding="utf-8", errors="replace")[:8000]
    except OSError:
        info["text"] = ""
    return info


def load_team() -> list[dict]:
    if not CONTRIBUTIONS_MD.exists():
        return []
    members = []
    try:
        text = CONTRIBUTIONS_MD.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) < 3:
            continue
        name = cells[0]
        if not name or name.lower() == "name" or set(name) <= {"-", ":", " "}:
            continue
        handle = cells[1].lstrip("@").strip()
        members.append(
            {
                "name": name,
                "handle": handle,
                "url": ("https://github.com/" + handle) if handle else "",
                "parts": cells[2].replace("\\_", "_").replace("<br />", "").strip(),
            }
        )
    return members


# --------------------------------------------------------------------------- app

app = Flask(__name__)
app.config["JSON_SORT_KEYS"] = False


@app.get("/")
def index():
    benchmarks = load_benchmarks()
    partitions = load_partitions()
    return render_template(
        "index.html",
        targets=TARGETS,
        env_check=ENV_CHECK,
        groups_order=["Setup", "Cluster", "Pipeline", "Experiments"],
        benchmarks=benchmarks,
        chart=chart_payload(benchmarks["groups"]),
        partitions=partitions,
        fault=load_fault(),
        team=load_team(),
        has_arch=ARCH_IMAGE.exists(),
        has_speedup=SPEEDUP_PNG.exists(),
        current=MANAGER.busy().summary() if MANAGER.busy() else None,
        repo_name=REPO_ROOT.name,
    )


@app.post("/api/run")
def api_run():
    payload = request.get_json(silent=True) or {}
    key = str(payload.get("target") or "").strip()
    busy = MANAGER.busy()
    if busy is not None:
        return jsonify({"error": "a run is already in progress", "job": busy.summary()}), 409

    if key == "env":
        job = Job("env", ENV_CHECK["label"], ["environment check"])
        MANAGER.start(job, _run_env_check)
        return jsonify({"job": job.summary()}), 202

    if key not in TARGET_BY_KEY:
        return jsonify({"error": "unknown target: %s" % key}), 400
    try:
        argv = build_argv(key, payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    target = TARGET_BY_KEY[key]
    job = Job(key, target["label"], argv)
    MANAGER.start(job, lambda j: _stream_process(j, argv))
    return jsonify({"job": job.summary()}), 202


@app.get("/api/job/<job_id>")
def api_job(job_id: str):
    job = MANAGER.get(job_id)
    if job is None:
        return jsonify({"error": "no such job"}), 404
    return jsonify(job.summary())


@app.get("/api/current")
def api_current():
    job = MANAGER.busy()
    return jsonify({"job": job.summary() if job else None})


@app.post("/api/stop")
def api_stop():
    payload = request.get_json(silent=True) or {}
    job_id = str(payload.get("job_id") or "").strip()
    job = MANAGER.get(job_id) if job_id else MANAGER.busy()
    if job is None:
        return jsonify({"error": "nothing is running"}), 404
    job.kill()
    return jsonify({"job": job.summary()})


@app.get("/api/stream/<job_id>")
def api_stream(job_id: str):
    job = MANAGER.get(job_id)
    if job is None:
        return jsonify({"error": "no such job"}), 404

    def generate():
        index = 0
        yield ": connected\n\n"
        while True:
            chunk, index, status = job.read_from(index)
            for line in chunk:
                yield "data: " + line.replace("\r", "") + "\n\n"
            if status != "running":
                remaining, index, status = job.read_from(index)
                for line in remaining:
                    yield "data: " + line.replace("\r", "") + "\n\n"
                yield "event: end\ndata: %s\n\n" % status
                return
            if not chunk:
                yield ": ping\n\n"
            time.sleep(0.2)

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"},
    )


@app.get("/docs/architecture.jpg")
def architecture():
    if not ARCH_IMAGE.exists():
        return jsonify({"error": "docs/architecture.jpg is missing"}), 404
    return send_from_directory(ARCH_IMAGE.parent, ARCH_IMAGE.name, max_age=0)


@app.get("/docs/speedup.png")
def speedup_plot():
    if not SPEEDUP_PNG.exists():
        return jsonify({"error": "docs/speedup.png is missing - run the benchmarks first"}), 404
    return send_from_directory(SPEEDUP_PNG.parent, SPEEDUP_PNG.name, max_age=0)


def main() -> None:
    parser = argparse.ArgumentParser(description="SANAD project dashboard (local only)")
    parser.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8000, help="port (default 8000)")
    parser.add_argument("--make", default="make", help="path to the make binary (default: make)")
    args = parser.parse_args()

    global MAKE_BIN
    MAKE_BIN = args.make or "make"

    print("SANAD dashboard -> http://%s:%d" % (args.host, args.port))
    print("repo: %s" % REPO_ROOT)
    if shutil.which(MAKE_BIN) is None:
        print("warning: '%s' was not found on PATH - the pipeline buttons need it." % MAKE_BIN)
        print("         Windows: run inside WSL or Git Bash with GNU make, or pass --make PATH.")
        print("         The equivalent commands are listed in web/README.md.")
    app.run(host=args.host, port=args.port, threaded=True, debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
