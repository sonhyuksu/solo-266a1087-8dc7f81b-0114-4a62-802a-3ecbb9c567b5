"""Flask 网页：把乱序请求日志 CSV 排成按 UTC 毫秒时间戳有序的时间线，
并在排好的时间线上离线回放一套熔断参数。

- 一次只排一份上传的 CSV（已有任务进行中时拒绝新上传）。
- 页面可设：内存中同时保留的记录条数、工作文件总字节数；排序与归并都不超限。
- 待发布的结果也算工作文件；原始 CSV 单独存放在 upload/，不计入工作文件。
- 空间不足时任务暂停并显示实际占用；调高字节上限后自动继续，
  已写完且仍需要的有序分段直接复用。
- 整份排完才开放下载。
- 回放读取当前已排好的 result.csv，不改动它，因此参数 / CSV 不合要求时
  原时间线仍可下载。回放使用排序任务的内存记录条数上限，结果只留在内存中。
- 重置或受理新上传会推进“回放代次”，旧回放即使晚到也不会再返回给页面。

单进程设计（任务状态在内存中），用 docker compose 一键启动。
"""

import os
import re
import shutil
import threading

from flask import Flask, jsonify, render_template, request, send_file

from replay import (ReplayInputError, ReplayJob, inspect_csv,
                    STATUS_RUNNING as REPLAY_RUNNING)
from sorter import (MIN_MEM_LIMIT, STATUS_DONE, STATUS_PAUSED, STATUS_RUNNING,
                    SortJob)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(BASE_DIR, "data"))
UPLOAD_DIR = os.path.join(DATA_DIR, "upload")   # 原始 CSV，单独存放，不计入工作文件
WORK_DIR = os.path.join(DATA_DIR, "work")       # 工作文件：有序分段 + 待发布结果
RESULT_PATH = os.path.join(WORK_DIR, "result.csv")
REPLAY_DIR = os.path.join(DATA_DIR, "replay")   # 回放期间的外存临时文件

MAX_MEM_LIMIT = 10_000_000
DEFAULT_REPLAY_MEM_LIMIT = 10_000   # 仅用于没有排序任务的内存记录条数上限兜底

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 2 * 1024 * 1024 * 1024  # 上传最大 2 GiB

_job_lock = threading.Lock()
_current_job = None

_replay_lock = threading.Lock()
_replay_job = None
_replay_generation = 0   # 重置 / 受理新上传后自增，用来丢弃晚到的旧回放结果


def parse_bytes(text):
    """接受 67108864、64M、512K、1G 这类写法，返回字节数。"""
    s = (text or "").strip().upper().replace(" ", "")
    m = re.fullmatch(r"(\d+)([KMG])?I?B?", s)
    if not m:
        raise ValueError("bad size")
    n = int(m.group(1))
    unit = m.group(2) or ""
    mult = {"": 1, "K": 1024, "M": 1024 ** 2, "G": 1024 ** 3}[unit]
    return n * mult


def dir_size(path):
    """目录下文件的实际占用字节数。"""
    total = 0
    try:
        for e in os.scandir(path):
            if e.is_file():
                total += e.stat().st_size
    except FileNotFoundError:
        pass
    return total


def clean_data():
    for d in (UPLOAD_DIR, WORK_DIR, REPLAY_DIR):
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d, exist_ok=True)


def _stop_replay_locked():
    """在持有 _replay_lock 时中止当前回放，并让它的结果永远失效。"""
    global _replay_job, _replay_generation
    job = _replay_job
    _replay_job = None
    _replay_generation += 1
    if job is not None and job.status == REPLAY_RUNNING:
        job.abort()
    return job


def _parse_positive_int(value):
    s = (value or "").strip()
    if not re.fullmatch(r"[+-]?\d+", s):
        raise ValueError
    return int(s, 10)


@app.get("/")
def index():
    return render_template("index.html")


@app.post("/upload")
def upload():
    global _current_job
    with _job_lock:
        if _current_job and _current_job.status in (STATUS_RUNNING, STATUS_PAUSED):
            return jsonify(error="已有排序任务进行中：一次只排一份 CSV，请等待完成或先重置"), 409
        f = request.files.get("file")
        if f is None or not f.filename:
            return jsonify(error="请选择要上传的 CSV 文件"), 400
        try:
            mem_limit = int((request.form.get("mem_limit") or "").strip())
            if not (MIN_MEM_LIMIT <= mem_limit <= MAX_MEM_LIMIT):
                raise ValueError
        except ValueError:
            return jsonify(error="内存记录条数上限需为 %d ~ %d 的整数"
                           % (MIN_MEM_LIMIT, MAX_MEM_LIMIT)), 400
        try:
            byte_limit = parse_bytes(request.form.get("byte_limit"))
            if byte_limit <= 0:
                raise ValueError
        except ValueError:
            return jsonify(error="工作文件字节上限格式不正确（如 67108864、64M、512K）"), 400
        has_header = request.form.get("has_header") == "on"
        ts_spec = request.form.get("ts_col") or ""

        # 受理新上传：旧回放立即作废，晚到的结果不会再显示
        with _replay_lock:
            old_replay = _stop_replay_locked()
        if old_replay is not None and old_replay.thread is not None:
            old_replay.thread.join(timeout=10)
        for d in (WORK_DIR, REPLAY_DIR, UPLOAD_DIR):
            shutil.rmtree(d, ignore_errors=True)
            os.makedirs(d, exist_ok=True)
        upload_path = os.path.join(UPLOAD_DIR, "input.csv")
        f.save(upload_path)

        job = SortJob(work_dir=WORK_DIR, upload_path=upload_path,
                      original_name=os.path.basename(f.filename),
                      has_header=has_header, ts_spec=ts_spec,
                      mem_limit=mem_limit, byte_limit=byte_limit)
        job.thread = threading.Thread(target=job.run, daemon=True)
        job.thread.start()
        _current_job = job
        return jsonify(ok=True)


@app.post("/settings")
def settings():
    """调整限制；排序中也可调。调高字节上限后暂停的任务自动继续。"""
    with _job_lock:
        job = _current_job
        if not job or job.status not in (STATUS_RUNNING, STATUS_PAUSED):
            return jsonify(error="当前没有进行中的任务"), 409
        mem_limit = None
        byte_limit = None
        raw_mem = (request.form.get("mem_limit") or "").strip()
        raw_bytes = (request.form.get("byte_limit") or "").strip()
        try:
            if raw_mem:
                mem_limit = int(raw_mem)
                if not (MIN_MEM_LIMIT <= mem_limit <= MAX_MEM_LIMIT):
                    raise ValueError
            if raw_bytes:
                byte_limit = parse_bytes(raw_bytes)
                if byte_limit <= 0:
                    raise ValueError
        except ValueError:
            return jsonify(error="限制格式不正确"), 400
        job.set_limits(mem_limit=mem_limit, byte_limit=byte_limit)
        return jsonify(ok=True)


@app.post("/reset")
def reset():
    """中止排序与回放并清空上传区、工作区与回放临时区。"""
    global _current_job
    with _job_lock:
        job = _current_job
        if job and job.status in (STATUS_RUNNING, STATUS_PAUSED):
            job.abort()
            job.thread.join(timeout=10)
    with _replay_lock:
        replay_job = _stop_replay_locked()
    if replay_job is not None and replay_job.thread is not None:
        replay_job.thread.join(timeout=10)
    with _job_lock:
        clean_data()
        _current_job = None
    return jsonify(ok=True)


def _start_replay_locked(threshold, cooldown_ms):
    """在持有 _job_lock 时作废旧回放并发起新一代回放；返回 (job, generation)。"""
    global _replay_job
    with _replay_lock:
        old = _stop_replay_locked()
        generation = _replay_generation
        job = ReplayJob(csv_path=RESULT_PATH,
                        work_dir=os.path.join(REPLAY_DIR, "job_%d" % generation),
                        timeout_threshold=threshold, cooldown_ms=cooldown_ms,
                        mem_limit=_current_job.mem_limit, generation=generation)
        _replay_job = job
    return old, job, generation


@app.post("/replay")
def start_replay():
    """在已完成的时间线上按给定熔断参数回放。"""
    try:
        threshold = _parse_positive_int(request.form.get("timeout_threshold"))
        if threshold < 1:
            raise ValueError
    except ValueError:
        return jsonify(error="连续超时阈值需为正整数"), 400
    try:
        cooldown_ms = _parse_positive_int(request.form.get("cooldown_ms"))
        if cooldown_ms < 0:
            raise ValueError
    except ValueError:
        return jsonify(error="冷却毫秒数需为非负整数"), 400

    with _job_lock:
        sorter_job = _current_job
        if not (sorter_job is not None and sorter_job.status == STATUS_DONE
                and os.path.exists(RESULT_PATH)):
            return jsonify(error="时间线尚未排完，请先完成一次排序"), 409
        try:
            inspect_csv(RESULT_PATH)
        except ReplayInputError as exc:
            return jsonify(error=str(exc)), 400
        old, job, generation = _start_replay_locked(threshold, cooldown_ms)
    if old is not None and old.thread is not None:
        old.thread.join(timeout=10)
    job.start()
    return jsonify(ok=True, generation=generation)


@app.get("/replay.json")
def replay_status():
    """回放状态与结果；旧一代（重置 / 新上传之前发起）的结果一律不返回。"""
    with _replay_lock:
        job = _replay_job
        generation = _replay_generation
    if job is None:
        return jsonify(status="idle", generation=generation)
    snap = job.snapshot()
    if job.generation != generation:
        return jsonify(status="idle", generation=generation)
    snap["generation"] = generation
    return jsonify(snap)


def _replay_meta():
    with _replay_lock:
        return _replay_generation, _replay_job is not None


@app.get("/status.json")
def status():
    job = _current_job
    if not job:
        generation, replay_active = _replay_meta()
        return jsonify(status="idle", replay_generation=generation,
                       replay_active=replay_active)
    snap = job.snapshot()
    snap["used_actual"] = dir_size(WORK_DIR)  # 磁盘上的实际占用
    snap["can_download"] = job.status == STATUS_DONE
    with _replay_lock:
        replay_generation = _replay_generation
        replay_active = _replay_job is not None
    snap["replay_generation"] = replay_generation
    snap["replay_active"] = replay_active
    return jsonify(snap)


@app.get("/preview")
def preview():
    job = _current_job
    if not job or job.status != STATUS_DONE:
        return jsonify(error="结果尚未就绪"), 409
    lines = []
    with open(RESULT_PATH, "r", encoding="utf-8", errors="replace") as fh:
        for _ in range(20):
            line = fh.readline()
            if not line:
                break
            lines.append(line.rstrip("\n")[:500])
    return jsonify(lines=lines)


@app.get("/download")
def download():
    job = _current_job
    if not job or job.status != STATUS_DONE or not os.path.exists(RESULT_PATH):
        return jsonify(error="整份排完才开放下载"), 409
    return send_file(RESULT_PATH, as_attachment=True,
                     download_name="sorted_%s" % job.original_name)


if __name__ == "__main__":
    clean_data()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
