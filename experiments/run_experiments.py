#!/usr/bin/env python3
"""
Performance experiments for the Fault Tolerant Topic-based File
Distribution Service (IT305, Groups 035 & 038).

Builds nothing itself - run `make` in the project root first.

Part-I : aggregate transfer rate vs number of concurrent clients,
         single-threaded vs multi-threaded server.
Part-II: Case 1 vs Case 2 vs Case 2 Enhanced for several failure
         probabilities (total / useful / redundant bytes, completion time,
         throughput, overhead).

Results (CSV + PNG) are written to ../Results/.

Examples
  python3 experiments/run_experiments.py --root "/path/to/dataset (1)/raw-img"
  python3 experiments/run_experiments.py --root ... --part 1 --clients 1,2,4,8,16,32
  python3 experiments/run_experiments.py --root ... --part 2 --probs 0,0.2,0.5,0.8 --runs 5

Multi-node (design: 1 server node + 2 client nodes): start the server by
hand on node A, then on nodes B and C at the same time run
  python3 experiments/run_experiments.py --root UNUSED --part 1 \
      --remote-server <ip_of_A> --port <port> --label single --clients 1,2,4,8
(the --remote-server mode only launches clients and records their numbers).
"""
import argparse
import csv
import os
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
RESULTS = os.path.join(ROOT, "Results")

CASES = [("Case1", "Part2_Case1"), ("Case2", "Part2_Case2"),
         ("Case2_Enhanced", "Part2_Case2_Enhanced")]

RESULT_RE = re.compile(r"^RESULT,(.*),(\d+),(\d+),(\d+),(\d+),(\d+),([\d.]+),([\d.]+)$")
SENT_RE = re.compile(r"bytes_sent=(\d+)")


def binary(case_dir, name):
    path = os.path.join(ROOT, case_dir, name)
    if not os.access(path, os.X_OK):
        sys.exit(f"{path} not found - run `make` in {ROOT} first")
    return path


def wait_port(host, port, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    sys.exit(f"server on port {port} did not start")


class Server:
    """Starts a server binary, captures its per-connection log."""

    def __init__(self, case_dir, args, port, seed=None):
        self.log = tempfile.NamedTemporaryFile("w+", suffix=".log", delete=False)
        env = dict(os.environ)
        if seed is not None:
            env["FAULT_SEED"] = str(seed)
        self.proc = subprocess.Popen([binary(case_dir, "server"), str(port)] + args,
                                     stdout=self.log, stderr=subprocess.STDOUT, env=env)
        wait_port("127.0.0.1", port)

    def stop(self):
        time.sleep(0.2)            # let the last log line be written
        self.proc.terminate()
        self.proc.wait()
        self.log.seek(0)
        text = self.log.read()
        self.log.close()
        os.unlink(self.log.name)
        # bytes_sent of every data connection (the probe connection sends 0)
        return sum(int(m) for m in SENT_RE.findall(text)), text


def run_clients(case_dir, host, port, topic, n, extra=()):
    """Runs n clients at the same time; returns (wall_seconds, [RESULT tuples])."""
    outs = [tempfile.mkdtemp(prefix="ftclient_") for _ in range(n)]
    t0 = time.perf_counter()
    procs = [subprocess.Popen([binary(case_dir, "client"), host, str(port), topic, o, *extra],
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
             for o in outs]
    results = []
    for p in procs:
        out, _ = p.communicate()
        if p.returncode != 0:
            print(f"    WARNING: a client exited with code {p.returncode}")
        for line in out.splitlines():
            m = RESULT_RE.match(line.strip())
            if m:
                results.append(m.groups())
    wall = time.perf_counter() - t0
    for o in outs:
        shutil.rmtree(o, ignore_errors=True)
    return wall, results


# --------------------------------------------------------------------- #
# Part I
# --------------------------------------------------------------------- #
def part1(a):
    rows = {"single": [], "multi": []}
    for mode in ("single", "multi"):
        if a.remote_server and a.label and mode != a.label:
            continue
        port = a.port
        srv = None if a.remote_server else Server("Part1", [a.root, mode], port)
        host = a.remote_server or "127.0.0.1"
        for n in a.clients:
            for run in range(1, a.runs + 1):
                wall, res = run_clients("Part1", host, port, a.topic, n)
                total = sum(int(r[3]) for r in res)
                per_client = [float(r[6]) for r in res]
                row = {
                    "mode": mode, "clients": n, "run": run,
                    "total_bytes": total, "wall_time_s": round(wall, 6),
                    "avg_client_time_s": round(statistics.mean(per_client), 6) if per_client else 0,
                    "max_client_time_s": round(max(per_client), 6) if per_client else 0,
                    "aggregate_rate_MBps": round(total / wall / 1e6, 3) if wall else 0,
                }
                rows[mode].append(row)
                print(f"  Part1 {mode:6s} clients={n:3d} run={run} "
                      f"rate={row['aggregate_rate_MBps']:9.2f} MB/s wall={wall:.3f}s")
        if srv:
            srv.stop()
        a.port += 1

    for mode, name in (("single", "Part1_SingleThread.csv"), ("multi", "Part1_MultiThread.csv")):
        if rows[mode]:
            write_csv(os.path.join(RESULTS, name), rows[mode])
    plot_part1(rows)
    return rows


# --------------------------------------------------------------------- #
# Part II
# --------------------------------------------------------------------- #
def part2(a):
    all_rows = {}
    for case, case_dir in CASES:
        rows = []
        for p in a.probs:
            for run in range(1, a.runs + 1):
                port = a.port
                a.port += 1
                srv = Server(case_dir, [a.root, str(p)], port, seed=1000 * run + int(p * 100))
                extra = (str(a.conns),) if case == "Case2_Enhanced" else ()
                _, res = run_clients(case_dir, "127.0.0.1", port, a.topic, 1, extra)
                server_tx, _ = srv.stop()
                if not res:
                    print(f"  {case} p={p} run={run}: client failed")
                    continue
                _, files, useful, received, _, conns, secs, _ = res[0]
                useful, received, secs = int(useful), int(received), float(secs)
                redundant = max(server_tx - useful, 0)
                row = {
                    "case": case, "failure_probability": p, "run": run, "files": int(files),
                    "useful_bytes": useful,
                    "total_bytes_transmitted": server_tx,
                    "client_bytes_received": received,
                    "redundant_bytes": redundant,
                    "connections": int(conns),
                    "completion_time_s": round(secs, 6),
                    "throughput_MBps": round(useful / secs / 1e6, 3) if secs else 0,
                    "overhead_pct": round(100.0 * redundant / useful, 3) if useful else 0,
                }
                rows.append(row)
                print(f"  {case:15s} p={p:<4} run={run} conns={conns:>3} "
                      f"time={secs:7.3f}s thr={row['throughput_MBps']:9.2f} MB/s "
                      f"overhead={row['overhead_pct']:8.2f}%")
        write_csv(os.path.join(RESULTS, f"{case}.csv"), rows)
        all_rows[case] = rows
    plot_part2(all_rows)
    return all_rows


# --------------------------------------------------------------------- #
# Output helpers
# --------------------------------------------------------------------- #
def write_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print(f"  wrote {os.path.relpath(path, ROOT)}")


def mean_by(rows, key, value):
    groups = {}
    for r in rows:
        groups.setdefault(r[key], []).append(r[value])
    xs = sorted(groups)
    return xs, [statistics.mean(groups[x]) for x in xs]


def _plt():
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        return plt
    except ImportError:
        print("  matplotlib not installed - CSV files written, graphs skipped "
              "(pip3 install matplotlib)")
        return None


COLORS = {"single": "#c0504d", "multi": "#2f6db5",
          "Case1": "#c0504d", "Case2": "#2f6db5", "Case2_Enhanced": "#3a9a5b"}


def plot_part1(rows):
    plt = _plt()
    if not plt or not (rows["single"] or rows["multi"]):
        return
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for mode, label in (("single", "Single-threaded"), ("multi", "Multi-threaded")):
        if rows[mode]:
            xs, ys = mean_by(rows[mode], "clients", "aggregate_rate_MBps")
            ax.plot(xs, ys, marker="o", color=COLORS[mode], label=label)
    ax.set_xlabel("Number of concurrent clients")
    ax.set_ylabel("Aggregate transfer rate (MB/s)")
    ax.set_title("Part-I: aggregate file transfer rate vs number of clients")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(RESULTS, "Part1_Throughput.png"), dpi=150)
    plt.close(fig)
    print("  wrote Results/Part1_Throughput.png")


def plot_part2(all_rows):
    plt = _plt()
    if not plt:
        return
    metrics = [("throughput_MBps", "Throughput (MB/s)", "Throughput"),
               ("overhead_pct", "Overhead = redundant / useful (%)", "Overhead")]
    for case, rows in all_rows.items():
        if not rows:
            continue
        for key, ylabel, suffix in metrics:
            fig, ax = plt.subplots(figsize=(7, 4.5))
            xs, ys = mean_by(rows, "failure_probability", key)
            ax.plot(xs, ys, marker="o", color=COLORS[case])
            ax.set_xlabel("Failure probability")
            ax.set_ylabel(ylabel)
            ax.set_title(f"Part-II {case.replace('_', ' ')}: {suffix.lower()} vs failure probability")
            ax.grid(alpha=0.3)
            fig.tight_layout()
            fig.savefig(os.path.join(RESULTS, f"{case}_{suffix}.png"), dpi=150)
            plt.close(fig)
    for key, ylabel, suffix in metrics + [("completion_time_s", "Completion time (s)", "Time")]:
        fig, ax = plt.subplots(figsize=(7, 4.5))
        for case, rows in all_rows.items():
            if rows:
                xs, ys = mean_by(rows, "failure_probability", key)
                ax.plot(xs, ys, marker="o", color=COLORS[case], label=case.replace("_", " "))
        ax.set_xlabel("Failure probability")
        ax.set_ylabel(ylabel)
        ax.set_title(f"Part-II comparison: {suffix.lower()}")
        ax.grid(alpha=0.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(os.path.join(RESULTS, f"Comparison_{suffix}.png"), dpi=150)
        plt.close(fig)
    print("  wrote Results/*.png for Part-II")


def floats(s):
    return [float(x) for x in s.split(",") if x.strip()]


def ints(s):
    return [int(x) for x in s.split(",") if x.strip()]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", required=True, help="topics root directory (e.g. .../raw-img)")
    ap.add_argument("--topic", default="gatto", help="topic used in the experiments (default gatto)")
    ap.add_argument("--part", choices=["1", "2", "all"], default="all")
    ap.add_argument("--clients", type=ints, default=ints("1,2,4,8,16"))
    ap.add_argument("--probs", type=floats, default=floats("0,0.1,0.2,0.3,0.5,0.7"))
    ap.add_argument("--runs", type=int, default=3, help="repetitions per point (averaged in graphs)")
    ap.add_argument("--conns", type=int, default=4, help="parallel connections for Case 2 Enhanced")
    ap.add_argument("--port", type=int, default=9500, help="first port to use")
    ap.add_argument("--remote-server", help="Part-I only: server already running on this host")
    ap.add_argument("--label", choices=["single", "multi"], help="mode of the remote server")
    a = ap.parse_args()
    if a.remote_server and not a.label:
        ap.error("--remote-server needs --label single|multi")
    if not a.remote_server and not os.path.isdir(a.root):
        ap.error(f"not a directory: {a.root}")
    os.makedirs(RESULTS, exist_ok=True)

    if a.part in ("1", "all"):
        print("=== Part-I ===")
        part1(a)
    if a.part in ("2", "all") and not a.remote_server:
        print("=== Part-II ===")
        part2(a)


if __name__ == "__main__":
    main()
