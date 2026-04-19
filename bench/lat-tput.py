#!/usr/bin/env python3
"""
bench/lat-tput.py

Parses result.txt produced by tput benchmark and generates a
latency-throughput scatter plot saved as bench/lat-tput.png.
"""

import sys
import os
import matplotlib.pyplot as plt

def parse_results(path):
    data = {"tput": [], "latAvg": [], "latP50": [], "latP90": [], "latP99": []}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or line.startswith("-"):
                continue
            parts = line.split()
            if len(parts) < 6:
                continue
            try:
                data["tput"].append(float(parts[5]))
                data["latAvg"].append(float(parts[1]))
                data["latP50"].append(float(parts[2]))
                data["latP90"].append(float(parts[3]))
                data["latP99"].append(float(parts[4]))
            except ValueError:
                continue
    return data

def main():
    result_file = sys.argv[1] if len(sys.argv) > 1 else "result.txt"
    if not os.path.exists(result_file):
        print(f"Error: {result_file} not found")
        sys.exit(1)

    data = parse_results(result_file)
    if not data["tput"]:
        print("No data found in result file")
        sys.exit(1)

    fig, ax = plt.subplots(figsize=(9, 6))

    ax.plot(data["tput"], data["latAvg"], "o-", label="latAvg",  color="#2196F3")
    ax.plot(data["tput"], data["latP50"], "s-", label="latP50",  color="#4CAF50")
    ax.plot(data["tput"], data["latP90"], "^-", label="latP90",  color="#FF9800")
    ax.plot(data["tput"], data["latP99"], "D-", label="latP99",  color="#F44336")

    ax.set_xlabel("Throughput (ops/sec)", fontsize=12)
    ax.set_ylabel("Latency (ms)", fontsize=12)
    ax.set_title("Latency vs Throughput", fontsize=14)
    ax.legend(fontsize=11)
    ax.grid(True, linestyle="--", alpha=0.5)

    out_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lat-tput.png")
    plt.tight_layout()
    plt.savefig(out_path, dpi=150)
    print(f"Plot saved to {out_path}")

if __name__ == "__main__":
    main()