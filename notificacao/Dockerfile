FROM python:3.12-slim

# Logs aparecem na hora em "docker compose logs" (sem buffer do Python)
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .

EXPOSE 8001
# Um único processo do uvicorn (sem --workers): um consumidor RabbitMQ
# e um único escritor SQLite por contêiner.
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8001"]
