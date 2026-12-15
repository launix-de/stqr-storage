"""Check the complete JSON Lines matrix and render a Markdown table."""
import json
import math
import sys

workloads = {"stat": 0, "open_read_close": 4096, "sequential_read": 131072,
             "random_read": 4096, "write_fsync": 4096}
if sys.argv[1:] == ["--metadata"]:
    workloads = {"stat": 0, "open_close": 0, "missing_stat": 0}
elif sys.argv[1:]:
    sys.exit("Usage: report.py [--metadata]")
pending = {(fs, name) for fs in ("ext4", "nfs", "fuse", "kstqr") for name in workloads}
rows = []
for line in sys.stdin:
    row = json.loads(line)
    fs, name = row["backend"], row["workload"]
    pending.remove((fs, name))
    rate, bandwidth = row["ops_s"], row["MiB_s"]
    cpu = row["guest_cpu_pct"]
    latency = row["latency_ns"]
    p50, p95, p99 = (latency[key] / 1000 for key in ("p50", "p95", "p99"))
    if not (row["ops"] >= 100 and row["seconds"] >= .5 and
            row["bytes_per_op"] == workloads[name] and
            math.isclose(rate, row["ops"] / row["seconds"]) and
            math.isclose(bandwidth, rate * workloads[name] / 2**20) and
            0 <= cpu <= 100 and 0 < p50 <= p95 <= p99 <= latency["max"] / 1000):
        sys.exit(f"Invalid measurements for {fs} {name}")
    rows.append(f"| {fs} | {name} | {rate:,.1f} | {bandwidth:.2f} | {cpu:.1f} | "
                f"{p50:.2f} | {p95:.2f} | {p99:.2f} |")
if pending:
    sys.exit(f"Missing measurements {pending}")
print("| Backend | Workload | Ops/s | MiB/s | CPU % | p50 µs | p95 µs | p99 µs |")
print("|---|---|---:|---:|---:|---:|---:|---:|")
print(*rows, sep="\n")
