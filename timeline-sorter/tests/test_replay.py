#!/usr/bin/env python3
"""离线回放（熔断试算）的测试，不依赖 Flask / pytest：

    python3 tests/test_replay.py

用一个独立的“事件列表”参考模型逐项对照回放引擎的结果，覆盖：
同毫秒先完成后发起、连续超时阈值、冷却与试探、跨状态切换的陈旧完成事件、
反复冷却、CSV / 参数校验，以及很小的内存记录条数上限下大量在途请求。
"""
import csv
import os
import random
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from replay import ReplayInputError, run_replay  # noqa: E402

PASS = 0
FAIL = 0

HEADER = ["timestamp_ms", "request_id", "duration_ms", "timed_out",
          "level", "service"]


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  ok  %s" % name)
    else:
        FAIL += 1
        print("FAIL  %s  %s" % (name, extra))


def write_csv(path, rows, header=HEADER, extra_columns=True):
    """rows 已按时间线顺序排好；写成排序页产出的那种 CSV。"""
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        if header:
            w.writerow(header)
        for row in rows:
            row = list(row)
            if extra_columns and len(row) == 4:
                row = row + ["INFO", "gateway"]
            w.writerow(row)
    return path


def model(rows, threshold, cooldown_ms):
    """参考实现：把所有事件排好序后逐条处理。"""
    events = []
    for seq, (ts, rid, dur, timed_out) in enumerate(rows):
        events.append((ts, 1, seq, "start", ts, rid, dur, timed_out))
        events.append((ts + dur, 0, seq, "complete", ts, rid, dur, timed_out))
    events.sort(key=lambda e: (e[0], e[1], e[2]))

    state = "closed"
    epoch = 0
    consec = 0
    cooldown_until = None
    admitted = 0
    blocked = 0
    switches = []
    start_info = {}

    def transition(new_state, at, rid):
        nonlocal state, epoch
        state = new_state
        epoch += 1
        switches.append({"time_ms": at, "state": new_state, "request_id": rid})

    for at, _kind, seq, what, ts, rid, dur, timed_out in events:
        if what == "start":
            admitted_here = False
            probe = False
            if state == "closed":
                admitted_here = True
            elif state == "open":
                if cooldown_until is not None and at >= cooldown_until:
                    transition("half_open", at, rid)
                    cooldown_until = None
                    admitted_here = True
                    probe = True
            if admitted_here:
                admitted += 1
                start_info[seq] = (epoch, probe)
            else:
                blocked += 1
                start_info[seq] = (None, False)
        else:
            epoch_at_start, probe = start_info[seq]
            if epoch_at_start is None or epoch_at_start != epoch:
                continue
            if probe:
                if state != "half_open":
                    continue
                if timed_out:
                    transition("open", at, rid)
                    cooldown_until = at + cooldown_ms
                else:
                    transition("closed", at, rid)
                    cooldown_until = None
                    consec = 0
            else:
                if state != "closed":
                    continue
                if timed_out:
                    consec += 1
                    if consec >= threshold:
                        transition("open", at, rid)
                        cooldown_until = at + cooldown_ms
                        consec = 0
                else:
                    consec = 0

    return {
        "admitted": admitted,
        "blocked": blocked,
        "switch_count": len(switches),
        "switches": switches[:20],
        "switches_truncated": len(switches) > 20,
    }


def run(rows, threshold, cooldown, mem=7, header=HEADER):
    tmp = tempfile.mkdtemp(prefix="replay-test-")
    try:
        path = write_csv(os.path.join(tmp, "timeline.csv"), rows, header)
        work = os.path.join(tmp, "work")
        result = run_replay(path, work, threshold, cooldown, mem)
        check("回放后清理临时文件", not os.path.exists(work))
        return result
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def compare(name, rows, threshold, cooldown, mem=7):
    want = model(rows, threshold, cooldown)
    got = run(rows, threshold, cooldown, mem=mem)
    keys = ("admitted", "blocked", "switch_count", "switches",
            "switches_truncated")
    same = all(got[k] == want[k] for k in keys)
    extra = ""
    if not same:
        extra = "\n  got  %r\n  want %r" % (
            {k: got[k] for k in keys}, {k: want[k] for k in keys})
    check(name, same, extra)
    return got


def case_basic():
    rows = []
    # 3 个连续超时 -> 熔断；冷却后试探成功 -> 恢复
    rows += [(1000, "a", 10, 1), (1000, "b", 5, 0)]
    rows += [(1005, "c", 10, 1), (1010, "d", 10, 1)]
    rows += [(1020, "e", 5, 0), (1020, "f", 5, 0)]
    rows += [(5000, "g", 5, 0), (5100, "h", 5, 0), (5200, "i", 5, 0)]
    got = compare("连续超时熔断 / 冷却试探恢复", rows, 3, 100, mem=4)
    check("基础用例确实熔断过", got["switch_count"] > 0, str(got))
    check("全程拦截数大于 0", got["blocked"] > 0, str(got))


def case_same_ms_order():
    # 同一毫秒：完成先于发起。b 在 1010 完成且未超时，c 在 1010 发起，
    # 必须先看 b 的完成（重置连续计数），再看 c 的发起。
    rows = [(1000, "a", 10, 1), (1000, "b", 10, 0), (1010, "c", 1, 1)]
    got = compare("同毫秒完成先于发起", rows, 2, 50)
    check("同毫秒用例没有熔断", got["switch_count"] == 0, str(got))


def case_stale_completion():
    # a 在 1010 超时熔断；b 早已放行（发起于 epoch 0），1030 才超时完成。
    # 这期间冷却期满、试探 c 成功恢复放行（epoch 3）。b 的陈旧完成必须被忽略：
    # 阈值 1，若误计入会再次熔断。
    rows = [(1000, "a", 10, 1), (1000, "b", 30, 1), (1010, "c", 5, 0),
            (1030, "d", 5, 0)]
    got = compare("跨状态切换的完成事件被忽略", rows, 1, 0, mem=4)
    states = [(s["state"], s["request_id"]) for s in got["switches"]]
    check("陈旧完成未导致额外切换",
          states == [("open", "a"), ("half_open", "c"), ("closed", "c")],
          str(states))
    check("陈旧完成之后的新请求正常放行", got["blocked"] == 0, str(got))


def case_probe_timeout():
    # 冷却期满第一个请求是试探且超时 -> 重新冷却；期间后续请求全部拦截
    rows = [(1000, "a", 10, 1), (1100, "b", 5, 0), (1110, "p1", 200, 1),
            (1150, "c", 5, 0), (1300, "d", 5, 0), (1410, "p2", 5, 0),
            (1420, "e", 5, 0)]
    got = compare("试探超时重新冷却", rows, 1, 100)
    states = [(s["state"], s["request_id"]) for s in got["switches"]]
    check("试探请求号出现在切换记录里",
          ("half_open", "p1") in states and ("open", "p1") in states, str(states))
    check("重新冷却后的试探成功恢复",
          ("half_open", "p2") in states and ("closed", "p2") in states, str(states))
    check("冷却期内与试探在途的请求全部拦截", got["blocked"] == 3, str(got))


def case_probe_exact_cooldown():
    # a 在 1010 完成超时、冷却 100 -> 1110 期满；恰好在 1110 发起的请求作试探
    rows = [(1000, "a", 10, 1), (1050, "b", 5, 0), (1110, "c", 5, 0)]
    got = compare("恰在冷却期满发起可试探", rows, 1, 100)
    check("恰在期满试探成功恢复", got["switch_count"] == 3, str(got))
    check("期满前被拦截", got["blocked"] == 1, str(got))


def case_no_timeout():
    rows = [(1000 + i * 7, "r%d" % i, 5, 0) for i in range(50)]
    got = compare("全部正常放行", rows, 3, 100)
    check("无超时不熔断", got["switch_count"] == 0 and got["blocked"] == 0,
          str(got))


def case_many_pending_small_mem():
    # 大量请求同时在途：完成事件的外存排序在很小的内存上限内完成
    rows = []
    ts = 1_000_000
    for i in range(400):
        rows.append((ts, "r%04d" % i, 1 + (i * 37) % 5000, 1 if i % 11 == 0 else 0))
        if i % 3 == 0:
            ts += 1
    got = compare("小内存上限下大量在途请求", rows, 4, 700, mem=4)
    check("大量在途请求全部放行",
          got["total_requests"] == 400 and got["admitted"] == 400
          and got["blocked"] == 0, str(got))


def case_many_switches_truncated():
    # 阈值 1 + 冷却 0：每次超时都熔断，试探总超时 -> 反复切换，超过 20 次
    rows = [(1000 + i, "r%d" % i, 1, 1) for i in range(60)]
    got = compare("切换超过 20 次时截断", rows, 1, 0, mem=4)
    check("只列最早 20 次切换", len(got["switches"]) == 20 and got["switches_truncated"],
          str(len(got["switches"])))


def case_header_only():
    got = run([], 2, 10)
    check("空时间线回放完成",
          got["admitted"] == 0 and got["blocked"] == 0 and got["switch_count"] == 0,
          str(got))


def case_fuzz():
    rng = random.Random(20261130)
    ok = True
    detail = ""
    for trial in range(40):
        n = rng.randrange(0, 80)
        rows = []
        ts = 1_700_000_000_000
        for i in range(n):
            ts += rng.choice([0, 0, 0, 1, 2, 3, 7])
            rows.append((ts, "r%d" % i, rng.choice([1, 2, 3, 5, 9, 20]),
                         1 if rng.random() < 0.45 else 0))
        threshold = rng.randrange(1, 5)
        cooldown = rng.choice([0, 0, 1, 2, 5, 30])
        mem = rng.choice([4, 5, 8, 16])
        want = model(rows, threshold, cooldown)
        got = run(rows, threshold, cooldown, mem=mem)
        keys = ("admitted", "blocked", "switch_count", "switches",
                "switches_truncated")
        if any(got[k] != want[k] for k in keys):
            ok = False
            detail = ("trial=%d thr=%d cd=%d mem=%d\n got=%r\n want=%r"
                      % (trial, threshold, cooldown, mem,
                         {k: got[k] for k in keys}, {k: want[k] for k in keys}))
            break
    check("40 组随机参数与参考模型一致", ok, detail)


def expect_input_error(name, rows, threshold, cooldown, contains, header=HEADER,
                       extra_columns=True):
    tmp = tempfile.mkdtemp(prefix="replay-test-")
    try:
        path = os.path.join(tmp, "timeline.csv")
        write_csv(path, rows, header, extra_columns)
        try:
            run_replay(path, os.path.join(tmp, "work"), threshold, cooldown, 8)
            check(name, False, "没有报错")
        except ReplayInputError as exc:
            check(name, contains in str(exc), str(exc))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def case_validation():
    good = [(1000, "a", 5, 0)]
    expect_input_error("缺少 timed_out 列报错",
                       [(1000, "a", 5)], 1, 0, "缺少必需列 timed_out",
                       header=["timestamp_ms", "request_id", "duration_ms"])
    expect_input_error("乱序时间线报错",
                       [(2000, "a", 5, 0), (1000, "b", 5, 0)], 1, 0,
                       "未按 timestamp_ms 升序")
    expect_input_error("duration_ms 非正整数报错",
                       [(1000, "a", 0, 0)], 1, 0, "duration_ms")
    expect_input_error("timed_out 非 0/1 报错",
                       [(1000, "a", 5, 2)], 1, 0, "timed_out")
    expect_input_error("request_id 为空报错",
                       [(1000, "  ", 5, 0)], 1, 0, "request_id 为空")
    expect_input_error("时间戳非整数报错",
                       [("x", "a", 5, 0)], 1, 0, "timestamp_ms")
    expect_input_error("无表头报错",
                       [(1000, "a", 5, 0)], 1, 0, "缺少必需列", header=None)
    for bad in (0, -3):
        expect_input_error("阈值 %d 报错" % bad, good, bad, 0, "连续超时阈值")
    expect_input_error("冷却为负报错", good, 1, -1, "冷却毫秒数")

    tmp = tempfile.mkdtemp(prefix="replay-test-")
    try:
        path = os.path.join(tmp, "empty.csv")
        open(path, "w").close()
        try:
            run_replay(path, os.path.join(tmp, "work"), 1, 0, 8)
            check("空文件报错", False, "没有报错")
        except ReplayInputError as exc:
            check("空文件报错", "没有表头" in str(exc), str(exc))
        try:
            run_replay(os.path.join(tmp, "missing.csv"),
                       os.path.join(tmp, "work"), 1, 0, 8)
            check("文件不存在报错", False, "没有报错")
        except ReplayInputError as exc:
            check("文件不存在报错", "找不到" in str(exc), str(exc))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def case_extra_columns():
    rows = [(1000, "a", 5, 0), (1020, "b", 5, 1)]
    got = compare("允许额外列与不同列顺序", rows, 2, 0)
    check("额外列不影响结果", got["blocked"] == 0, str(got))


def main():
    tests = [case_basic, case_same_ms_order, case_stale_completion,
             case_probe_timeout, case_probe_exact_cooldown, case_no_timeout,
             case_many_pending_small_mem, case_many_switches_truncated,
             case_header_only, case_fuzz, case_validation,
             case_extra_columns]
    for fn in tests:
        print("[%s]" % fn.__name__)
        fn()
    print("\n%d passed, %d failed" % (PASS, FAIL))
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
