FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV DATA_DIR=/app/data \
    PORT=8000
EXPOSE 8000

# 单进程运行：任务状态保存在进程内存中
CMD ["python", "app.py"]
