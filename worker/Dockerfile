FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py .

# Forma "exec" para o Python ser o PID 1 e receber o SIGTERM do `docker stop`.
CMD ["python", "worker.py"]
