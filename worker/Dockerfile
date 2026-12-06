FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY transform.py worker.py ./
# -u = print logs immediately, so docker compose logs shows them live
CMD ["python", "-u", "worker.py"]
