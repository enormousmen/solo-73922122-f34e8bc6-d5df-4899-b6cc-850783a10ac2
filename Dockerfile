FROM python:3.12-slim

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000
# 单进程即可：并发安全由数据库行锁保证；如需多 worker 同样安全（锁在库里）
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
