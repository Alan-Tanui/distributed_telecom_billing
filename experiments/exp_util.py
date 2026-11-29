"""Helpers shared by the Week 11 and Week 12 experiments: result rows, CSV/JSON output, load generators,
process CPU/memory sampling and the reproducibility record."""
import csv
import json
import os
import platform
import subprocess
import sys
import threading
import time

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from experiments.ft_metrics import percentile  # noqa: E402

SUMMARY, DETAIL = [], {}


def numeric(value):
    if isinstance(value, bool) or str(value) in ("True", "False"):
        return 1 if str(value) == "True" else 0
    try:
        return float(value)
    except (TypeError, ValueError):
        return ""


def add(experiment, variant, metric, value, unit="", series=None, param=None):
    """series = the line in a chart (e.g. a transport); param = the x value (e.g. payload bytes)."""
    if isinstance(value, float):
        value = round(value, 4)
    SUMMARY.append({"experiment": experiment, "variant": variant, "series": series or variant, "param_num": "" if param is None else param,
                    "metric": metric, "value": value, "value_num": numeric(value), "unit": unit})
    print(f"  {experiment:<26} {variant:<34} {metric:<28} {value} {unit}")


def write_csv(path, rows, fields):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


SUMMARY_FIELDS = ["experiment", "variant", "series", "param_num", "metric", "value", "value_num", "unit"]


def finish(prefix, results_dir, args):
    write_csv(os.path.join(results_dir, f"{prefix}_summary.csv"), SUMMARY, SUMMARY_FIELDS)
    env = environment()
    env["args"] = vars(args)
    with open(os.path.join(results_dir, f"{prefix}_experiment_summary.json"), "w") as f:
        json.dump({"environment": env, "summary": SUMMARY, "details": DETAIL}, f, indent=2, default=str)
    print(f"\nSaved: {results_dir}/{prefix}_summary.csv, {prefix}_experiment_summary.json")


def environment():
    mem = ""
    try:
        with open("/proc/meminfo") as f:
            mem = f.readline().split(":")[1].strip()
    except OSError:
        pass
    return {"platform": platform.platform(), "python": platform.python_version(), "cpu_count": os.cpu_count(),
            "memory": mem, "in_docker": os.path.exists("/.dockerenv"), "date": time.strftime("%Y-%m-%d %H:%M:%S"),
            "network": "loopback 127.0.0.1 (bandwidth/latency emulated where stated)",
            "git_or_zip": "see REPRODUCIBILITY.md"}


# ------------------------------------------------------------------ load generation
def run_clients(n, fn, seconds, warmup=0.0):
    """n threads each call fn(thread index, call index) in a loop for `seconds`. Returns ops, errors, latencies (ms)."""
    lat, errors, ops = [], [0], [0]
    lock = threading.Lock()
    stop_at = time.perf_counter() + warmup + seconds
    measure_from = time.perf_counter() + warmup

    def worker(i):
        k, mine, err = 0, [], 0
        while time.perf_counter() < stop_at:
            t0 = time.perf_counter()
            try:
                fn(i, k)
                ok = True
            except Exception:
                ok, err = False, err + 1
            t1 = time.perf_counter()
            if t0 >= measure_from and ok:
                mine.append((t1 - t0) * 1000.0)
            k += 1
        with lock:
            lat.extend(mine)
            errors[0] += err
            ops[0] += len(mine)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return {"ops": ops[0], "errors": errors[0], "lat": lat, "ops_per_s": ops[0] / seconds,
            "p50": percentile(lat, 50), "p95": percentile(lat, 95), "p99": percentile(lat, 99),
            "mean": sum(lat) / len(lat) if lat else 0.0}


def jitter_ms(latencies):
    """Mean absolute difference of consecutive latencies (RFC 3550 style jitter)."""
    if len(latencies) < 2:
        return 0.0
    return sum(abs(b - a) for a, b in zip(latencies, latencies[1:])) / (len(latencies) - 1)


# ------------------------------------------------------------------ process resources (Linux /proc)
_TICK = os.sysconf("SC_CLK_TCK") if hasattr(os, "sysconf") else 100

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    _k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _psapi = ctypes.WinDLL("psapi", use_last_error=True)
    _k32.OpenProcess.restype = wintypes.HANDLE
    _k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    _k32.CloseHandle.argtypes = [wintypes.HANDLE]

    class _FILETIME(ctypes.Structure):
        _fields_ = [("lo", wintypes.DWORD), ("hi", wintypes.DWORD)]

    class _PMC(ctypes.Structure):
        _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [
            (n, ctypes.c_size_t) for n in ("PeakWorkingSetSize", "WorkingSetSize", "QuotaPeakPagedPoolUsage",
                                           "QuotaPagedPoolUsage", "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage",
                                           "PagefileUsage", "PeakPagefileUsage")]

    def _open(pid):
        return _k32.OpenProcess(0x1000, False, int(pid))          # PROCESS_QUERY_LIMITED_INFORMATION


def cpu_seconds(pid):
    """CPU seconds (user + kernel) of a process on THIS machine, or None when it cannot be read."""
    if sys.platform == "win32":
        h = _open(pid)
        if not h:
            return None
        try:
            c, e, k, u = _FILETIME(), _FILETIME(), _FILETIME(), _FILETIME()
            if not _k32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                return None
            return (((k.hi << 32) | k.lo) + ((u.hi << 32) | u.lo)) / 1e7
        finally:
            _k32.CloseHandle(h)
    try:
        with open(f"/proc/{pid}/stat") as f:
            parts = f.read().rsplit(")", 1)[1].split()
        return (int(parts[11]) + int(parts[12])) / _TICK
    except (OSError, IndexError, ValueError):
        return None


def rss_mb(pid):
    """Resident memory in MB, or None when it cannot be read."""
    if sys.platform == "win32":
        h = _open(pid)
        if not h:
            return None
        try:
            pmc = _PMC()
            pmc.cb = ctypes.sizeof(pmc)
            if not _psapi.GetProcessMemoryInfo(h, ctypes.byref(pmc), pmc.cb):
                return None
            return pmc.WorkingSetSize / 1048576.0
        finally:
            _k32.CloseHandle(h)
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return None


def start_bench_server():
    proc = subprocess.Popen([sys.executable, os.path.join(PROJECT_ROOT, "rpc", "bench_server.py")],
                            stdout=subprocess.PIPE, stdin=subprocess.PIPE, text=True, cwd=PROJECT_ROOT,
                            env={**os.environ, "PYTHONPATH": PROJECT_ROOT})
    info = json.loads(proc.stdout.readline())
    return proc, info
