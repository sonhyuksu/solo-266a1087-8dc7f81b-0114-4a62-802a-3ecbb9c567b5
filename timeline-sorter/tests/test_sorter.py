#!/usr/bin/env python3
"""排序引擎的端到端测试（不依赖 Flask / pytest，直接运行）：

    python3 tests/test_sorter.py

覆盖：正确性、同毫秒稳定序、空间不足暂停 -> 调高上限继续、
分段复用不重算、工作文件字节核算、表头/无表头、坏时间戳报错。
"""
import csv
import io
import os
import shutil
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from sorter import (STATUS_DONE, STATUS_ERROR, STATUS_PAUSED, SortJob)  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  ok  %s" % name)
    else:
        FAIL += 1
        print("FAIL  %s  %s" % (name, extra))


def make_csv(path, rows, header=("timestamp_ms", "level", "request_id")):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        if header:
            w.writerow(header)
        w.writerows(rows)


def expected_bytes(rows, header, ts_idx):
    """Python 稳定排序即为期望结果（sorted 稳定，同毫秒保持原顺序）。"""
    sio = io.StringIO()
    w = csv.writer(sio, lineterminator="\n")
    if header:
        w.writerow(header)
    for row in sorted(rows, key=lambda r: int(r[ts_idx])):
        w.writerow(row)
    return sio.getvalue().encode("utf-8")


def dir_size(path):
    return sum(e.stat().st_size for e in os.scandir(path) if e.is_file())


def run_job(job, raise_on_pause=None, step=0, timeout=60):
    """跑一个任务；raise_on_pause 非空时在暂停时把字节上限调高 step。"""
    violations = []

    orig_wait = job.wait_for_space

    def checked_wait(needed):
        orig_wait(needed)
        with job.lock:
            if job.used > job.byte_limit:
                violations.append((job.used, job.byte_limit))

    job.wait_for_space = checked_wait

    t = threading.Thread(target=job.run, daemon=True)
    t.start()
    pauses = 0
    deadline = time.time() + timeout
    while t.is_alive():
        if time.time() > deadline:
            job.abort()
            raise AssertionError("job timed out")
        if job.status == STATUS_PAUSED:
            pauses += 1
            if raise_on_pause:
                with job.lock:
                    cur = job.byte_limit
                job.set_limits(byte_limit=cur + step)
            time.sleep(0.01)
        else:
            time.sleep(0.002)
    t.join()
    return pauses, violations


def new_job(tmp, name, rows, header, mem, byte_limit, ts_spec="", has_header=True):
    up = os.path.join(tmp, "upload")
    work = os.path.join(tmp, "work")
    os.makedirs(up, exist_ok=True)
    os.makedirs(work, exist_ok=True)
    csv_path = os.path.join(up, "input.csv")
    make_csv(csv_path, rows, header)
    return SortJob(work_dir=work, upload_path=csv_path, original_name=name,
                   has_header=has_header, ts_spec=ts_spec,
                   mem_limit=mem, byte_limit=byte_limit)


def test_correct_and_stable(tmp):
    import random
    rng = random.Random(7)
    n = 30_000
    rows = [[str(1_700_000_000_000 + rng.randrange(0, 50_000) // 3 * 3),
             "INFO", "req-%08d" % i] for i in range(n)]
    job = new_job(tmp, "a.csv", rows, ("timestamp_ms", "level", "request_id"),
                  mem=500, byte_limit=1 << 40)
    run_job(job)
    check("大上限直接完成", job.status == STATUS_DONE, job.message)
    got = open(os.path.join(tmp, "work", "result.csv"), "rb").read()
    want = expected_bytes(rows, ("timestamp_ms", "level", "request_id"), 0)
    check("结果与稳定排序逐字节一致", got == want,
          "got %d bytes, want %d bytes" % (len(got), len(want)))
    check("结果文件计入工作文件占用",
          job.used == dir_size(os.path.join(tmp, "work")) == len(got),
          "used=%d dir=%d result=%d" % (job.used, dir_size(os.path.join(tmp, "work")), len(got)))


def test_pause_resume_and_reuse(tmp):
    import random
    rng = random.Random(11)
    n = 12_000
    rows = [[str(1_700_000_000_000 + rng.randrange(0, 20_000)),
             "WARN", "req-%08d" % i] for i in range(n)]
    header = ("timestamp_ms", "level", "request_id")
    want = expected_bytes(rows, header, 0)
    # 初始上限只够写约 1/3 的工作文件 -> 必然多次暂停
    first_limit = len(want) // 3
    job = new_job(tmp, "b.csv", rows, header, mem=400, byte_limit=first_limit)
    pauses, violations = run_job(job, raise_on_pause=True, step=len(want) // 4)
    check("空间不足时暂停过", pauses > 0, "pauses=%d" % pauses)
    check("调高上限后完成", job.status == STATUS_DONE, job.message)
    check("任何时刻占用都未超限", not violations, str(violations[:3]))
    got = open(os.path.join(tmp, "work", "result.csv"), "rb").read()
    check("结果仍然正确", got == want)
    # 分段复用：分块只应发生 ceil(n/mem) 次，不会重算
    import math
    check("有序分段未重算", job.runs_created == math.ceil(n / 400),
          "runs_created=%d" % job.runs_created)
    check("最终占用不超过最终上限", job.used <= job.byte_limit)


def test_tiny_limits(tmp):
    # 内存下限附近 + 很紧的字节上限：mem=16 -> 归并路数 8，300 行产生 19 个分段，
    # 必然走多轮归并
    rows = [[str(1000 - i), "x", "r%d" % i] for i in range(300)]
    header = ("timestamp_ms", "level", "request_id")
    want = expected_bytes(rows, header, 0)
    job = new_job(tmp, "c.csv", rows, header, mem=16, byte_limit=64)
    pauses, violations = run_job(job, raise_on_pause=True, step=256)
    check("小内存小上限完成", job.status == STATUS_DONE, job.message)
    check("小上限未超限", not violations, str(violations[:3]))
    got = open(os.path.join(tmp, "work", "result.csv"), "rb").read()
    check("小上限结果正确", got == want)
    check("小上限发生过多轮归并", job.merge_pass >= 3, "passes=%d" % job.merge_pass)


def test_header_only(tmp):
    job = new_job(tmp, "d.csv", [], ("timestamp_ms", "level"), mem=100,
                  byte_limit=1 << 20)
    run_job(job)
    check("仅表头完成", job.status == STATUS_DONE, job.message)
    got = open(os.path.join(tmp, "work", "result.csv"), "rb").read()
    check("仅表头结果正确", got == b"timestamp_ms,level\n", repr(got))


def test_no_header_and_ts_index(tmp):
    rows = [[str(5 - i), "payload%d" % i] for i in range(5)]
    job = new_job(tmp, "e.csv", rows, None, mem=100, byte_limit=1 << 20,
                  ts_spec="0", has_header=False)
    run_job(job)
    check("无表头完成", job.status == STATUS_DONE, job.message)
    got = open(os.path.join(tmp, "work", "result.csv"), "rb").read()
    want = expected_bytes(rows, None, 0)
    check("无表头结果正确", got == want, "%r vs %r" % (got, want))


def test_ts_by_name(tmp):
    rows = [["a1", str(9 - i)] for i in range(3)]
    header = ("request_id", "ts")
    job = new_job(tmp, "f.csv", rows, header, mem=100, byte_limit=1 << 20,
                  ts_spec="ts")
    run_job(job)
    got = open(os.path.join(tmp, "work", "result.csv"), "rb").read()
    want = expected_bytes(rows, header, 1)
    check("按列名指定时间戳列", job.status == STATUS_DONE and got == want, job.message)


def test_bad_timestamp(tmp):
    rows = [["not-a-number", "x"], ["123", "y"]]
    job = new_job(tmp, "g.csv", rows, ("timestamp_ms", "level"), mem=100,
                  byte_limit=1 << 20)
    run_job(job)
    check("坏时间戳报错", job.status == STATUS_ERROR and "时间戳" in job.message,
          job.message)


def main():
    tmp = tempfile.mkdtemp(prefix="sorter-test-")
    os.chdir(tmp)  # 每个用例在 tmp 下各自建目录，互不干扰
    try:
        for fn in (test_correct_and_stable, test_pause_resume_and_reuse,
                   test_tiny_limits, test_header_only,
                   test_no_header_and_ts_index, test_ts_by_name,
                   test_bad_timestamp):
            sub = os.path.join(tmp, fn.__name__)
            os.makedirs(sub, exist_ok=True)
            print("[%s]" % fn.__name__)
            fn(sub)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("\n%d passed, %d failed" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
