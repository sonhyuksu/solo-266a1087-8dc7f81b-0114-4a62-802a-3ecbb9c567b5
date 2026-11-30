#!/usr/bin/env python3
"""生成一份乱序的请求日志 CSV，用于演示/测试。

用法: python3 scripts/gen_logs.py 输出路径 [行数] [种子]
"""
import csv
import random
import sys

LEVELS = ("INFO", "WARN", "ERROR", "DEBUG")
SERVICES = ("gateway", "auth", "order", "billing", "notify")


def main():
    out = sys.argv[1] if len(sys.argv) > 1 else "logs.csv"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 100_000
    seed = int(sys.argv[3]) if len(sys.argv) > 3 else 42
    rng = random.Random(seed)
    base = 1_700_000_000_000  # 某天的 UTC 毫秒起点
    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["timestamp_ms", "level", "service", "request_id", "message"])
        for i in range(n):
            # 故意乱序；并制造大量同毫秒记录以验证稳定序
            ts = base + rng.randrange(0, 3_600_000) // 7 * 7
            w.writerow([ts, rng.choice(LEVELS), rng.choice(SERVICES),
                        "req-%08d" % i, "path=/v1/trace span=%d" % rng.randrange(1000)])
    print("wrote %d rows -> %s" % (n, out))


if __name__ == "__main__":
    main()
