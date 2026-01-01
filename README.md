# Vital Watch 🩺

**AI-driven alerting and notification pipeline for wearable health devices.**

This repository contains the services and dashboard built for the AI Partner Catalyst project. The system consumes alerts from wearables, uses Vertex AI (Gemini) to analyze severity and create tailored messages, synthesizes audio via ElevenLabs, uploads audio to Google Cloud Storage, saves enriched alerts to BigQuery, and finally notifies users via voice calls (Twilio).

---
## Demo



https://github.com/user-attachments/assets/e1849f23-0a14-4ffb-a100-506cbc7e2f80


---
## System Architecture

![vital-watch-architecture](https://github.com/user-attachments/assets/3a7b1184-69a5-442b-990c-44c8d5e6352a)

---

## 🔍 Features

- LLM-based alert analysis using Vertex AI Gemini
- Audio generation using ElevenLabs and upload to Google Cloud Storage
- Push notifications via Twilio (voice calls)
- Kafka-based streaming pipeline (consume -> enrich -> generate audio -> notify)
- Streamlit dashboard for monitoring alerts and vitals
- Persisted alerts in BigQuery

---

## 🧩 Architecture Overview

- Input: wearable alerts are produced to Kafka topic `wearable.alerts.http`
- LLM Service: consumes alerts, calls Gemini, publishes enriched records to `wearable.text`
- Audio Service: consumes `wearable.text`, generates audio, uploads to GCS, publishes to `wearable.audio` and saves final record to BigQuery
- Call Service: consumes `wearable.audio` and triggers Twilio voice calls with signed audio URLs
- Dashboard: Streamlit app (in `dashboard/`) reads BigQuery and shows alert history

---

## ⚙️ Prerequisites

- Python 3.10+ (recommended)
- Kafka cluster (Confluent or compatible) and credentials
- Google Cloud project with:
  - Vertex AI access
  - BigQuery dataset/table (example: `ai-partner-catalyst-481901.vital_watch.alert_history`)
  - GCS bucket for audio (default in code: `ai-catalyst-audio`)
  - Service account key JSON (placed at `key.json` or use `GOOGLE_APPLICATION_CREDENTIALS`)
- ElevenLabs API key and voice ID
- Twilio account SID, Auth Token, and a verified Twilio phone number

Check `requirements.txt` for Python dependencies (installable with pip).

---

## 🛠️ Setup (Local)

1. Clone the repo:

```bash
git clone https://github.com/Akshata4/vital-watch.git
cd vital-watch
```

2. Create and activate virtual env, then install deps:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

3. Configure credentials and settings:
- Place your Google service account JSON at the repo root as `key.json`, or set `GOOGLE_APPLICATION_CREDENTIALS` to its path.
- Edit `main.py` and/or set environment variables for Kafka and API keys:
  - `BOOTSTRAP_SERVERS`, `KAFKA_API_KEY`, `KAFKA_API_SECRET`
  - `ELEVENLABS_API_KEY`, `ELEVENLABS_VOICE_ID`
  - `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM_NUMBER`
  - Optionally set `GOOGLE_CLOUD_REGION` (defaults to `us-east1` in code)
- Populate `user_data.json` (sample users) so LLM has context for personalized messages

> Note: Some values are currently defined as placeholders in `main.py` for convenience — consider using environment variables or a separate config in production.

---

## ▶️ Running Locally

- Start the main services (LLM, audio, and call services):

```bash
python main.py
```
This will start three background threads that consume/produce Kafka messages as configured.

- Run the dashboard (Streamlit):

```bash
streamlit run dashboard/app.py --server.port 8080 --server.address 0.0.0.0 --server.enableWebsocketCompression=false --server.enableCORS=false
```

- Test Twilio call logic locally by running `notifications.py` (update test values in the `__main__` block first).

---

## 🐳 Docker / Deployment

- Build and run with Docker (example):

```bash
docker build -t vital-watch .
# pass env vars and mount key.json if needed
docker run -p 8080:8080 --env GOOGLE_APPLICATION_CREDENTIALS=/app/key.json -v $(pwd)/key.json:/app/key.json vital-watch
```

- Deploy to Cloud Run using the provided `deploy.sh` (update region and service name as needed):

```bash
./deploy.sh
```

---

## ⚠️ Notes & Caveats

- The project assumes a working Kafka cluster and correct SASL credentials.
- Ensure the GCS bucket and BigQuery table exist and your service account has the required permissions (storage.objectAdmin, bigquery.dataEditor, etc.).
- Be cautious with API keys and service account files — avoid committing them to source control.

---

## 📘 Development & Contributing

- Fork and open PRs with focused changes.
- Prefer environment variables and secrets management for credentials.
- Add unit and integration tests where applicable.


---

Happy building! ✅
