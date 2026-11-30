"""外存归并排序引擎。

把一份乱序的请求日志 CSV 按 UTC 毫秒时间戳排成时间线：

- 稳定排序：同一毫秒的记录沿用原 CSV 中的先后顺序（用全局序号做次序键）。
- 内存受限：任何时刻内存中保留的记录条数不超过 mem_limit
  （分块阶段每块 <= mem_limit 条；归并阶段 输入缓冲 + 堆 合计 <= mem_limit 条）。
- 工作文件字节受限：所有有序分段和待发布的最终结果都算工作文件，
  写入前逐一核算，累计占用不得超过 byte_limit；原始 CSV 单独存放，不计入。
- 空间不足时暂停（status=paused），调高 byte_limit 后自动继续；
  已写完且仍需要的有序分段保留在磁盘上直接复用，不重算。
"""

import csv
import heapq
import io
import os
import threading
from collections import deque

STATUS_RUNNING = "running"
STATUS_PAUSED = "paused"
STATUS_DONE = "done"
STATUS_ERROR = "error"

FAN_CAP = 64                 # 单轮归并最多打开的输入分段数（文件句柄保护）
FLUSH_BYTES = 128 * 1024     # 归并输出缓冲的刷新阈值
MIN_MEM_LIMIT = 16           # 归并至少需要 2 路输入，内存下限设得再小也没有意义

# 自动识别时间戳列时依次尝试的表头名（小写）
TS_CANDIDATES = (
    "timestamp_ms", "timestamp", "ts", "time_ms", "time",
    "event_time", "datetime", "created_at", "epoch_ms", "millis", "ms",
)


class Aborted(Exception):
    """任务被用户中止。"""


def parse_ts(value, where):
    """把字段值解析成 UTC 毫秒整数，失败时抛出带行号信息的 ValueError。"""
    if value is None:
        raise ValueError("%s 缺少时间戳列" % where)
    s = value.strip()
    try:
        return int(s)
    except ValueError:
        pass
    try:
        return int(float(s))
    except ValueError:
        raise ValueError("%s 的时间戳 %r 不是 UTC 毫秒整数" % (where, s))


def resolve_ts_idx(spec, header):
    """根据用户指定（列名或 0 起始序号）或表头自动识别时间戳列下标。"""
    spec = (spec or "").strip()
    if spec:
        if spec.isdigit():
            idx = int(spec)
            if header is not None and idx >= len(header):
                raise ValueError("时间戳列序号 %d 超出表头列数 %d" % (idx, len(header)))
            return idx
        if header is None:
            raise ValueError("无表头时，时间戳列请填写 0 起始的列序号")
        lower = [h.strip().lower() for h in header]
        name = spec.lower()
        if name in lower:
            return lower.index(name)
        raise ValueError("表头中找不到时间戳列 %r" % spec)
    if header:
        lower = [h.strip().lower() for h in header]
        for cand in TS_CANDIDATES:
            if cand in lower:
                return lower.index(cand)
    return 0


class RunReader:
    """顺序读取一个有序分段；读完后立即删除文件并释放其占用额度。

    分段文件每行 = [全局序号, 原始各列...]。
    """

    def __init__(self, job, path, buf_size, ts_idx):
        self.job = job
        self.path = path
        self.size = os.path.getsize(path)
        self.ts_idx = ts_idx
        self.buf_size = buf_size
        self.f = open(path, "r", encoding="utf-8", newline="")
        self.reader = csv.reader(self.f)
        self.buf = deque()
        self.eof = False
        self.deleted = False

    def next(self):
        """返回 (ts, seq, row)；分段读完时删除文件并返回 None。"""
        while not self.buf:
            if self.eof:
                self.close(delete=True)
                return None
            self._fill()
        return self.buf.popleft()

    def _fill(self):
        for _ in range(self.buf_size):
            try:
                row = next(self.reader)
            except StopIteration:
                self.eof = True
                break
            seq = int(row[0])
            ts = parse_ts(row[self.ts_idx + 1] if self.ts_idx + 1 < len(row) else None,
                          "分段 %s" % os.path.basename(self.path))
            self.buf.append((ts, seq, row))

    def close(self, delete=False):
        if not self.f.closed:
            self.f.close()
        if delete and not self.deleted:
            try:
                os.remove(self.path)
            except FileNotFoundError:
                pass
            self.job.add_used(-self.size)
            self.deleted = True


class CheckedWriter:
    """带空间核算的输出写入器：每写一行前先确认工作文件总字节不超限。"""

    def __init__(self, job, path):
        self.job = job
        self.path = path
        self.f = open(path, "wb")
        self._sio = io.StringIO()
        self._writer = csv.writer(self._sio, lineterminator="\n")
        self._lines = []
        self._bytes = 0
        self.written = 0

    def write_row(self, row):
        self._sio.seek(0)
        self._sio.truncate(0)
        self._writer.writerow(row)
        data = self._sio.getvalue().encode("utf-8")
        self._lines.append(data)
        self._bytes += len(data)
        if self._bytes >= FLUSH_BYTES:
            self.flush()

    def flush(self):
        for data in self._lines:
            self.job.wait_for_space(len(data))
            self.f.write(data)
            self.job.add_used(len(data))
            self.written += len(data)
        self._lines = []
        self._bytes = 0

    def close(self):
        try:
            self.flush()
        finally:
            self.f.close()


class SortJob:
    """一次排序任务：一次只排一份 CSV。状态机 running -> paused -> done/error。"""

    def __init__(self, work_dir, upload_path, original_name,
                 has_header, ts_spec, mem_limit, byte_limit):
        self.work_dir = work_dir
        self.upload_path = upload_path
        self.original_name = original_name
        self.has_header = has_header
        self.ts_spec = ts_spec
        self.mem_limit = mem_limit
        self.byte_limit = byte_limit

        self.lock = threading.Condition()
        self.status = STATUS_RUNNING
        self.phase = "split"          # split -> merge -> done
        self.message = ""
        self.pause_needed = None
        self.abort_flag = False

        self.used = 0                 # 工作文件已用字节（与磁盘实际占用一致）
        self.rows_in = 0              # 已读入的原始记录数
        self.rows_out = 0             # 归并阶段累计写出的记录数
        self.runs_created = 0
        self.merge_pass = 0
        self.runs = []                # 待归并分段 [{path, bytes, rows}]
        self.run_seq = 0
        self.header = None
        self.ts_idx = None
        self.result_entry = None
        self.thread = None

    # ---------- 供外部（Flask 线程）调用 ----------

    def set_limits(self, mem_limit=None, byte_limit=None):
        with self.lock:
            if mem_limit is not None:
                self.mem_limit = mem_limit
            if byte_limit is not None:
                self.byte_limit = byte_limit
            self.lock.notify_all()

    def abort(self):
        with self.lock:
            self.abort_flag = True
            self.lock.notify_all()

    def snapshot(self):
        with self.lock:
            return {
                "status": self.status,
                "phase": self.phase,
                "message": self.message,
                "pause_needed": self.pause_needed,
                "mem_limit": self.mem_limit,
                "byte_limit": self.byte_limit,
                "used": self.used,
                "rows_in": self.rows_in,
                "rows_out": self.rows_out,
                "runs_created": self.runs_created,
                "runs_left": len(self.runs),
                "merge_pass": self.merge_pass,
                "original_name": self.original_name,
            }

    # ---------- 工作线程内部 ----------

    def add_used(self, delta):
        with self.lock:
            self.used += delta

    def wait_for_space(self, needed):
        """等到“当前占用 + needed <= 上限”才返回，否则暂停任务。"""
        with self.lock:
            while True:
                if self.abort_flag:
                    raise Aborted()
                if self.used + needed <= self.byte_limit:
                    if self.status == STATUS_PAUSED:
                        self.status = STATUS_RUNNING
                        self.pause_needed = None
                        self.message = ""
                    return
                self.status = STATUS_PAUSED
                self.pause_needed = needed
                self.message = (
                    "工作文件空间不足：待写入 %d B，当前占用 %d B，上限 %d B。"
                    "调高字节上限后自动继续。" % (needed, self.used, self.byte_limit)
                )
                self.lock.wait(timeout=1.0)

    def run(self):
        try:
            os.makedirs(self.work_dir, exist_ok=True)
            self._split()
            self.phase = "merge"
            self._merge_all()
            with self.lock:
                self.status = STATUS_DONE
                self.phase = "done"
                self.message = ""
        except Aborted:
            pass
        except Exception as exc:
            with self.lock:
                self.status = STATUS_ERROR
                self.message = "%s: %s" % (type(exc).__name__, exc)

    # ---------- 阶段一：分块排序，落盘成有序分段 ----------

    def _split(self):
        with open(self.upload_path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            first = next(reader, None)
            if first is None:
                raise ValueError("CSV 文件为空")
            if self.has_header:
                self.header = first
                self.ts_idx = resolve_ts_idx(self.ts_spec, self.header)
                rows_iter = reader
            else:
                self.ts_idx = resolve_ts_idx(self.ts_spec, None)
                rows_iter = _chain_first(first, reader)
            buf = []
            seq = 0
            for row in rows_iter:
                if not row:
                    continue
                lineno = seq + (2 if self.has_header else 1)
                ts = parse_ts(row[self.ts_idx] if self.ts_idx < len(row) else None,
                              "第 %d 行" % lineno)
                buf.append((ts, seq, row))
                seq += 1
                self.rows_in = seq
                if len(buf) >= self.mem_limit:
                    self._flush_run(buf)
                    buf = []
            if buf:
                self._flush_run(buf)

    def _flush_run(self, buf):
        # 稳定排序：时间戳相同按全局序号，即原 CSV 中的先后顺序
        buf.sort(key=lambda t: (t[0], t[1]))
        sio = io.StringIO()
        w = csv.writer(sio, lineterminator="\n")
        for _ts, seq, row in buf:
            w.writerow([seq] + row)
        data = sio.getvalue().encode("utf-8")
        self.wait_for_space(len(data))
        path = os.path.join(self.work_dir, "run_%06d.csv" % self.run_seq)
        self.run_seq += 1
        with open(path, "wb") as out:
            out.write(data)
        self.add_used(len(data))
        self.runs.append({"path": path, "bytes": len(data), "rows": len(buf)})
        self.runs_created += 1

    # ---------- 阶段二：多路归并 ----------

    def _fan_in(self):
        """返回 (单轮归并路数, 每路缓冲条数)，保证 缓冲+堆 合计 <= mem_limit 条。"""
        mem = max(self.mem_limit, MIN_MEM_LIMIT)
        fan = max(2, min(FAN_CAP, mem // 2))
        buf = max(1, (mem - fan) // fan)
        return fan, buf

    def _merge_all(self):
        if not self.runs:
            # 只有表头（或全空行）的 CSV：仍产出一份结果文件
            out_path = os.path.join(self.work_dir, "result.csv")
            writer = CheckedWriter(self, out_path)
            try:
                if self.header is not None:
                    writer.write_row(self.header)
                writer.close()
            finally:
                if not writer.f.closed:
                    writer.f.close()
            self.result_entry = {"path": out_path, "bytes": writer.written, "rows": 0}
            return
        while True:
            fan, _ = self._fan_in()
            if len(self.runs) <= fan:
                # 最后一轮：输出即待发布结果（同样算工作文件）
                self.result_entry = self._merge_group(self.runs, final=True)
                self.runs = [self.result_entry]
                return
            group = self.runs[:fan]
            entry = self._merge_group(group, final=False)
            self.runs = self.runs[fan:] + [entry]

    def _merge_group(self, group, final):
        fan, buf_size = self._fan_in()
        readers = [RunReader(self, r["path"], buf_size, self.ts_idx) for r in group]
        if final:
            out_path = os.path.join(self.work_dir, "result.csv")
        else:
            out_path = os.path.join(self.work_dir, "run_%06d.csv" % self.run_seq)
            self.run_seq += 1
        writer = CheckedWriter(self, out_path)
        rows = 0
        try:
            if final and self.header is not None:
                writer.write_row(self.header)
            heap = []
            for i, rd in enumerate(readers):
                item = rd.next()
                if item is not None:
                    heapq.heappush(heap, (item[0], item[1], i, item[2]))
            while heap:
                _ts, _seq, i, row = heapq.heappop(heap)
                writer.write_row(row[1:] if final else row)  # 结果里去掉内部序号列
                rows += 1
                self.rows_out += 1
                item = readers[i].next()
                if item is not None:
                    heapq.heappush(heap, (item[0], item[1], i, item[2]))
            writer.close()
        finally:
            for rd in readers:
                rd.close(delete=False)
        self.merge_pass += 1
        return {"path": out_path, "bytes": writer.written, "rows": rows}


def _chain_first(first, reader):
    yield first
    yield from reader
