FROM python:3.12-slim

# Install system deps for confluent-kafka / librdkafka
RUN apt-get update && apt-get install -y --no-install-recommends \
    librdkafka-dev build-essential && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PORT=8080
CMD ["python", "main.py"]
