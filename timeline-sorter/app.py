"""Flask 网页：把乱序请求日志 CSV 排成按 UTC 毫秒时间戳有序的时间线。

- 一次只排一份上传的 CSV（已有任务进行中时拒绝新上传）。
- 页面可设：内存中同时保留的记录条数、工作文件总字节数；排序与归并都不超限。
- 待发布的结果也算工作文件；原始 CSV 单独存放在 upload/，不计入工作文件。
- 空间不足时任务暂停并显示实际占用；调高字节上限后自动继续，
  已写完且仍需要的有序分段直接复用。
- 整份排完才开放下载。

单进程设计（任务状态在内存中），用 docker compose 一键启动。
"""

import os
import re
import shutil
import threading

from flask import Flask, jsonify, render_template, request, send_file

from sorter import (MIN_MEM_LIMIT, STATUS_DONE, STATUS_PAUSED, STATUS_RUNNING,
                    SortJob)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(BASE_DIR, "data"))
UPLOAD_DIR = os.path.join(DATA_DIR, "upload")   # 原始 CSV，单独存放，不计入工作文件
WORK_DIR = os.path.join(DATA_DIR, "work")       # 工作文件：有序分段 + 待发布结果
RESULT_PATH = os.path.join(WORK_DIR, "result.csv")

MAX_MEM_LIMIT = 10_000_000

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 2 * 1024 * 1024 * 1024  # 上传最大 2 GiB

_job_lock = threading.Lock()
_current_job = None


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
    for d in (UPLOAD_DIR, WORK_DIR):
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d, exist_ok=True)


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

        clean_data()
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
    """中止当前任务并清空上传区与工作区。"""
    global _current_job
    with _job_lock:
        job = _current_job
        if job and job.status in (STATUS_RUNNING, STATUS_PAUSED):
            job.abort()
            job.thread.join(timeout=10)
        clean_data()
        _current_job = None
        return jsonify(ok=True)


@app.get("/status.json")
def status():
    job = _current_job
    if not job:
        return jsonify(status="idle")
    snap = job.snapshot()
    snap["used_actual"] = dir_size(WORK_DIR)  # 磁盘上的实际占用
    snap["can_download"] = job.status == STATUS_DONE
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
