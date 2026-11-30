"""离线回放：在排好序的时间线上试算熔断参数。

输入是一份**已按 timestamp_ms 升序排好**的 CSV（排序页产出的 result.csv），
必须包含以下列（按表头名识别）：

    timestamp_ms  请求发起时刻（UTC 毫秒）
    request_id    请求号
    duration_ms   请求耗时（正整数毫秒）
    timed_out     是否超时（0 / 1）

回放规则
--------
- 事件按时间推进；**同一毫秒先处理完成、再处理发起**。完成事件按
  (完成时刻, 时间线上的先后) 排序，发起事件沿用时间线顺序。
- 起初放行。连续超时达到阈值即熔断；冷却期满后只放行第一个请求作试探。
  试探成功则恢复放行，试探超时则重新冷却。
- 只有“已放行”且“从发起到完成之间没有发生状态切换”的请求，完成时才
  能影响熔断（用于丢弃跨状态切换的陈旧结果）。

内存约束
--------
待完成请求的完成事件用**外存归并排序**落盘，任何时刻内存中保留的记录条数
不超过传入的 mem_limit（与排序页的内存记录条数上限同义）。因此即使大量
请求同时在途，回放也能在该上限内算完。
"""

import csv
import heapq
import os
import shutil
import struct
import threading

STATUS_RUNNING = "running"
STATUS_DONE = "done"
STATUS_ERROR = "error"
STATUS_ABORTED = "aborted"

STATE_CLOSED = "closed"
STATE_OPEN = "open"
STATE_HALF_OPEN = "half_open"

REQUIRED_COLUMNS = ("timestamp_ms", "request_id", "duration_ms", "timed_out")

FAN_CAP = 64                  # 单轮归并最多打开的输入分段数
MAX_LISTED_SWITCHES = 20      # 页面只列最早的 20 次状态切换

_FLAG_ADMITTED = 1
_FLAG_PROBE = 2
_ADMISSION_FMT = "<IB"        # 发起时的状态轮次 + 放行/试探标记
_ADMISSION_SIZE = struct.calcsize(_ADMISSION_FMT)
_MAX_ADMISSION_PAGE = 1024    # 每页缓存的放行记录条数上限（实际还受 mem_limit 约束）


class ReplayError(Exception):
    """回放失败。"""


class ReplayInputError(ReplayError):
    """参数或 CSV 内容不符合回放要求（消息直接展示给值班员）。"""


class ReplayAborted(Exception):
    """回放被重置 / 新上传中止。"""


def _strip_lower(value):
    return (value or "").strip().lower()


def resolve_columns(header):
    """在表头中定位回放所需的四列，返回 {列名: 下标}。"""
    if not header:
        raise ReplayInputError("CSV 没有表头：回放需要由表头给出 "
                               "timestamp_ms、request_id、duration_ms、timed_out 列")
    names = [_strip_lower(h) for h in header]
    cols = {}
    for wanted in REQUIRED_COLUMNS:
        if wanted not in names:
            raise ReplayInputError("CSV 缺少必需列 %s（需要 %s）"
                                   % (wanted, "、".join(REQUIRED_COLUMNS)))
        cols[wanted] = names.index(wanted)
    return cols


def inspect_csv(csv_path):
    """只读表头，供发起回放前做快速校验。"""
    try:
        f = open(csv_path, "r", encoding="utf-8-sig", newline="")
    except FileNotFoundError:
        raise ReplayInputError("找不到已排序的时间线 CSV，请先完成一次排序")
    with f:
        reader = csv.reader(f)
        header = next(reader, None)
    return resolve_columns(header)


def _is_blank(row):
    return not row or all(not (cell or "").strip() for cell in row)


def _cell(row, idx, name, lineno):
    if idx >= len(row):
        raise ReplayInputError("第 %d 行缺少 %s 列" % (lineno, name))
    return row[idx]


def _parse_int(text, name, lineno, minimum=None):
    s = (text or "").strip()
    try:
        value = int(s, 10)
    except (TypeError, ValueError):
        raise ReplayInputError("第 %d 行的 %s %r 不是整数" % (lineno, name, s))
    if minimum is not None and value < minimum:
        raise ReplayInputError("第 %d 行的 %s 必须是 >= %d 的整数"
                               % (lineno, name, minimum))
    return value


class _RunWriter:
    """把内存中的完成事件写成一个有序分段（CSV：完成时刻, 序号, 是否超时, 请求号）。"""

    def __init__(self, path):
        self.path = path
        self.f = open(path, "w", encoding="utf-8", newline="")
        self.writer = csv.writer(self.f, lineterminator="\n")
        self.rows = 0

    def write(self, records):
        for rec in records:
            self.writer.writerow(rec)
            self.rows += 1

    def close(self):
        self.f.close()


class _RunReader:
    """顺序读取一个完成事件分段，内存里最多缓存 prefetch 条记录。"""

    def __init__(self, path, prefetch):
        self.path = path
        self.prefetch = max(1, prefetch)
        self.f = open(path, "r", encoding="utf-8", newline="")
        self.reader = csv.reader(self.f)
        self.buf = []
        self.eof = False

    def next(self):
        if not self.buf:
            if self.eof:
                return None
            for _ in range(self.prefetch):
                try:
                    row = next(self.reader)
                except StopIteration:
                    self.eof = True
                    break
                self.buf.append((int(row[0]), int(row[1]), int(row[2]), row[3]))
            if not self.buf:
                return None
        return self.buf.pop(0)

    def close(self):
        self.f.close()


def _fan_in(mem_limit):
    """返回 (归并路数, 每路预取条数)，保证 堆 + 各路段缓冲 <= mem_limit。"""
    mem = max(4, int(mem_limit))
    fan = max(2, min(FAN_CAP, mem // 2))
    prefetch = max(1, (mem - fan) // fan)
    return fan, prefetch


def _read_completion_runs(csv_path, cols, work_dir, mem_limit, abort_check):
    """第一遍读取 CSV：校验字段并把完成事件切成有序分段。"""
    ts_idx = cols["timestamp_ms"]
    rid_idx = cols["request_id"]
    dur_idx = cols["duration_ms"]
    to_idx = cols["timed_out"]

    buffer_limit = max(1, int(mem_limit) - 1)  # 再留 1 条给当前解析行
    runs = []
    run_no = 0
    total = 0
    last_ts = None

    def flush(buf):
        nonlocal run_no
        buf.sort(key=lambda r: (r[0], r[1]))
        path = os.path.join(work_dir, "done_%06d.csv" % run_no)
        run_no += 1
        writer = _RunWriter(path)
        try:
            writer.write(buf)
        finally:
            writer.close()
        runs.append({"path": path, "rows": writer.rows})
        buf.clear()

    buf = []
    with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        next(reader, None)  # 表头
        for row in reader:
            if abort_check():
                raise ReplayAborted()
            if _is_blank(row):
                continue
            lineno = reader.line_num
            ts = _parse_int(_cell(row, ts_idx, "timestamp_ms", lineno),
                            "timestamp_ms", lineno)
            duration = _parse_int(_cell(row, dur_idx, "duration_ms", lineno),
                                  "duration_ms", lineno, minimum=1)
            timed_out = _parse_int(_cell(row, to_idx, "timed_out", lineno),
                                   "timed_out", lineno)
            if timed_out not in (0, 1):
                raise ReplayInputError("第 %d 行的 timed_out 必须是 0 或 1，实际为 %d"
                                       % (lineno, timed_out))
            request_id = _cell(row, rid_idx, "request_id", lineno).strip()
            if not request_id:
                raise ReplayInputError("第 %d 行的 request_id 为空" % lineno)
            if last_ts is not None and ts < last_ts:
                raise ReplayInputError(
                    "CSV 未按 timestamp_ms 升序排列（第 %d 行：%d < %d）"
                    % (lineno, ts, last_ts))
            last_ts = ts
            buf.append((ts + duration, total, timed_out, request_id))
            total += 1
            if len(buf) >= buffer_limit:
                flush(buf)
        if buf:
            flush(buf)
    return runs, total


def _merge_group(group, out_path, prefetch, abort_check):
    """多路归并一组完成事件分段；返回输出分段描述。"""
    readers = [_RunReader(entry["path"], prefetch) for entry in group]
    rows = 0
    writer = _RunWriter(out_path)
    try:
        heap = []
        for i, rd in enumerate(readers):
            item = rd.next()
            if item is not None:
                heapq.heappush(heap, (item[0], item[1], i, item))
        while heap:
            _ts, _seq, i, item = heapq.heappop(heap)
            writer.write([item])
            rows += 1
            nxt = readers[i].next()
            if nxt is not None:
                heapq.heappush(heap, (nxt[0], nxt[1], i, nxt))
            if rows % 2048 == 0 and abort_check():
                raise ReplayAborted()
    finally:
        writer.close()
        for rd in readers:
            rd.close()
        for entry in group:
            try:
                os.remove(entry["path"])
            except FileNotFoundError:
                pass
    return {"path": out_path, "rows": rows}


def _merge_all_runs(runs, work_dir, mem_limit, abort_check):
    """多轮归并，最终得到唯一一份按 (完成时刻, 序号) 有序的完成事件文件。"""
    if not runs:
        return None
    if len(runs) == 1:
        return runs[0]["path"]
    fan, prefetch = _fan_in(mem_limit)
    run_no = 0
    while len(runs) > fan:
        merged = []
        for start in range(0, len(runs), fan):
            group = runs[start:start + fan]
            path = os.path.join(work_dir, "merge_%06d.csv" % run_no)
            run_no += 1
            merged.append(_merge_group(group, path, prefetch, abort_check))
        runs = merged
    final_path = os.path.join(work_dir, "completions.csv")
    _merge_group(runs, final_path, prefetch, abort_check)
    return final_path


class _StartReader:
    """按时间线顺序读出 (发起时刻, 序号, 请求号)。"""

    def __init__(self, csv_path, cols, abort_check=None):
        self.f = open(csv_path, "r", encoding="utf-8-sig", newline="")
        self.reader = csv.reader(self.f)
        next(self.reader, None)
        self.ts_idx = cols["timestamp_ms"]
        self.rid_idx = cols["request_id"]
        self.seq = 0
        self.abort_check = abort_check or (lambda: False)

    def next(self):
        for row in self.reader:
            if not (self.seq % 2048) and self.abort_check():
                raise ReplayAborted()
            if _is_blank(row):
                continue
            lineno = self.reader.line_num
            ts = _parse_int(_cell(row, self.ts_idx, "timestamp_ms", lineno),
                            "timestamp_ms", lineno)
            rid = _cell(row, self.rid_idx, "request_id", lineno).strip()
            item = (ts, self.seq, rid)
            self.seq += 1
            return item
        return None

    def close(self):
        self.f.close()


class _CompletionReader:
    """按 (完成时刻, 序号) 顺序读出完成事件。"""

    def __init__(self, path):
        self.f = open(path, "r", encoding="utf-8", newline="")
        self.reader = csv.reader(self.f)

    def next(self):
        try:
            row = next(self.reader)
        except StopIteration:
            return None
        return (int(row[0]), int(row[1]), int(row[2]), row[3])

    def close(self):
        self.f.close()


def _read_admission(fd, seq):
    data = os.pread(fd, _ADMISSION_SIZE, seq * _ADMISSION_SIZE)
    if len(data) != _ADMISSION_SIZE:
        return None
    return struct.unpack(_ADMISSION_FMT, data)


class _AdmissionTable:
    """按时间线序号存 8 字节放行记录（状态轮次 + 标记），用定长分页缓存。

    缓存最多保留两页放行记录，页大小随 mem_limit 收缩，因此待完成请求再多，
    内存中同时保留的记录条数也不会超过上限。
    """

    def __init__(self, fd, page_records):
        self.fd = fd
        self.page_records = max(1, int(page_records))
        self.page_bytes = self.page_records * _ADMISSION_SIZE
        self.pages = {}
        self.order = []

    def put(self, seq, epoch, flags):
        page_no, offset = divmod(seq, self.page_records)
        page = self.pages.get(page_no)
        if page is None:
            page = bytearray(self.page_bytes)
            self._evict_if_needed()
            self.pages[page_no] = page
            self.order.append(page_no)
        struct.pack_into(_ADMISSION_FMT, page, offset * _ADMISSION_SIZE,
                         epoch & 0xFFFFFFFF, flags)

    def _evict_if_needed(self):
        while len(self.order) >= 2:
            self._write_page(self.order.pop(0))

    def _write_page(self, page_no):
        page = self.pages.pop(page_no)
        base = page_no * self.page_bytes
        for i in range(0, len(page), _ADMISSION_SIZE):
            chunk = page[i:i + _ADMISSION_SIZE]
            if any(chunk):
                os.pwrite(self.fd, bytes(chunk), base + i)

    def get(self, seq):
        page_no, offset = divmod(seq, self.page_records)
        page = self.pages.get(page_no)
        if page is not None:
            return struct.unpack_from(_ADMISSION_FMT, page,
                                      offset * _ADMISSION_SIZE)
        return _read_admission(self.fd, seq)

    def flush(self):
        while self.order:
            self._write_page(self.order.pop(0))


def _process_events(csv_path, completion_path, cols, threshold, cooldown_ms,
                    admission_path, total_requests, mem_limit, abort_check):
    """按时间顺序合并发起 / 完成事件，跑熔断状态机。"""
    starts = _StartReader(csv_path, cols, abort_check)
    comps = _CompletionReader(completion_path) if completion_path else None
    fd = os.open(admission_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o600)
    # 事件流本身占 2 条，其余留给放行记录缓存（两页）
    page_records = min(_MAX_ADMISSION_PAGE, max(1, (max(4, mem_limit) - 2) // 2))
    admissions = _AdmissionTable(fd, page_records)

    state = STATE_CLOSED
    epoch = 0
    consecutive_timeouts = 0
    cooldown_until = None
    admitted = 0
    blocked = 0
    switch_count = 0
    switches = []

    def switch_to(new_state, at, request_id):
        nonlocal state, epoch, switch_count
        state = new_state
        epoch += 1
        switch_count += 1
        if len(switches) < MAX_LISTED_SWITCHES:
            switches.append({
                "time_ms": at,
                "state": new_state,
                "request_id": request_id,
            })

    def on_start(event):
        nonlocal admitted, blocked, cooldown_until
        ts, seq, request_id = event
        if state == STATE_CLOSED:
            flags = _FLAG_ADMITTED
            admitted += 1
        elif state == STATE_OPEN:
            if cooldown_until is not None and ts >= cooldown_until:
                # 冷却期满后的第一个请求：放行作试探
                switch_to(STATE_HALF_OPEN, ts, request_id)
                cooldown_until = None
                flags = _FLAG_ADMITTED | _FLAG_PROBE
                admitted += 1
            else:
                flags = 0
                blocked += 1
        else:  # 试探在途：其余请求继续拦截
            flags = 0
            blocked += 1
        admissions.put(seq, epoch, flags)

    def on_completion(event):
        nonlocal consecutive_timeouts, cooldown_until
        complete_ts, seq, timed_out, request_id = event
        record = admissions.get(seq)
        if record is None:
            return
        epoch_at_start, flags = record
        if not (flags & _FLAG_ADMITTED):
            return
        # 发起后跨过状态切换的陈旧结果不影响熔断
        if epoch_at_start != epoch:
            return
        is_probe = bool(flags & _FLAG_PROBE)
        if is_probe:
            if state != STATE_HALF_OPEN:
                return
            if timed_out:
                switch_to(STATE_OPEN, complete_ts, request_id)
                cooldown_until = complete_ts + cooldown_ms
                consecutive_timeouts = 0
            else:
                switch_to(STATE_CLOSED, complete_ts, request_id)
                cooldown_until = None
                consecutive_timeouts = 0
            return

        if state != STATE_CLOSED:
            return
        if timed_out:
            consecutive_timeouts += 1
            if consecutive_timeouts >= threshold:
                switch_to(STATE_OPEN, complete_ts, request_id)
                cooldown_until = complete_ts + cooldown_ms
                consecutive_timeouts = 0
        else:
            consecutive_timeouts = 0

    try:
        start_event = starts.next()
        comp_event = comps.next() if comps else None
        while start_event is not None or comp_event is not None:
            if abort_check():
                raise ReplayAborted()
            # 同一毫秒先完成、再发起
            if comp_event is not None and (
                    start_event is None or comp_event[0] <= start_event[0]):
                on_completion(comp_event)
                comp_event = comps.next()
            else:
                on_start(start_event)
                start_event = starts.next()
    finally:
        starts.close()
        if comps:
            comps.close()
        try:
            admissions.flush()
        finally:
            os.close(fd)

    return {
        "total_requests": total_requests,
        "admitted": admitted,
        "blocked": blocked,
        "switch_count": switch_count,
        "switches": switches,
        "switches_truncated": switch_count > len(switches),
        "memory_limit": max(4, int(mem_limit)),
    }


def run_replay(csv_path, work_dir, timeout_threshold, cooldown_ms, mem_limit,
               abort_check=None):
    """同步执行一次回放，返回结果字典；失败抛 ReplayInputError / ReplayAborted。"""
    if abort_check is None:
        def abort_check():
            return False
    try:
        threshold = int(timeout_threshold)
    except (TypeError, ValueError):
        raise ReplayInputError("连续超时阈值必须是正整数")
    if threshold < 1:
        raise ReplayInputError("连续超时阈值必须是正整数")
    try:
        cooldown = int(cooldown_ms)
    except (TypeError, ValueError):
        raise ReplayInputError("冷却毫秒数必须是非负整数")
    if cooldown < 0:
        raise ReplayInputError("冷却毫秒数必须是非负整数")
    try:
        mem = int(mem_limit)
    except (TypeError, ValueError):
        raise ReplayInputError("内存记录条数上限无效")
    mem = max(4, mem)

    cols = inspect_csv(csv_path)
    os.makedirs(work_dir, exist_ok=True)
    try:
        runs, total = _read_completion_runs(csv_path, cols, work_dir, mem,
                                            abort_check)
        completion_path = _merge_all_runs(runs, work_dir, mem, abort_check)
        result = _process_events(
            csv_path, completion_path, cols, threshold, cooldown,
            os.path.join(work_dir, "admission.bin"), total, mem, abort_check)
        result.update({
            "threshold": threshold,
            "cooldown_ms": cooldown,
            "memory_limit": mem,
        })
        return result
    except (OSError, ReplayInputError):
        # 文件被“受理新上传 / 重置”删掉时这里读到的报错不算真正的输入问题
        if abort_check():
            raise ReplayAborted()
        raise
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


class ReplayJob:
    """一次异步回放任务；结果只保存在内存中。"""

    def __init__(self, csv_path, work_dir, timeout_threshold, cooldown_ms,
                 mem_limit, generation=0):
        self.csv_path = csv_path
        self.work_dir = work_dir
        self.timeout_threshold = timeout_threshold
        self.cooldown_ms = cooldown_ms
        self.mem_limit = mem_limit
        self.generation = generation

        self.lock = threading.Lock()
        self.status = STATUS_RUNNING
        self.message = ""
        self.result = None
        self.abort_flag = False
        self.thread = None

    def start(self):
        if self.thread is not None:
            return
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def abort(self):
        self.abort_flag = True

    def _aborted(self):
        return self.abort_flag

    def run(self):
        try:
            result = run_replay(self.csv_path, self.work_dir,
                                self.timeout_threshold, self.cooldown_ms,
                                self.mem_limit, abort_check=self._aborted)
            with self.lock:
                self.status = STATUS_DONE
                self.result = result
                self.message = ""
        except ReplayAborted:
            with self.lock:
                self.status = STATUS_ABORTED
                self.message = "回放已中止"
        except ReplayInputError as exc:
            with self.lock:
                self.status = STATUS_ERROR
                self.message = str(exc)
        except Exception as exc:  # pragma: no cover - 防御性
            with self.lock:
                self.status = STATUS_ERROR
                self.message = "%s: %s" % (type(exc).__name__, exc)

    def snapshot(self):
        with self.lock:
            return {
                "status": self.status,
                "message": self.message,
                "result": self.result,
                "generation": self.generation,
                "params": {
                    "timeout_threshold": self.timeout_threshold,
                    "cooldown_ms": self.cooldown_ms,
                },
            }
