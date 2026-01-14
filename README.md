# Vital Watch 🩺

**AI-driven alerting and notification pipeline for wearable health devices.**

This repository contains the services and dashboard built for the AI Partner Catalyst project. The system consumes alerts from wearables, uses Vertex AI (Gemini) to analyze severity and create tailored messages, synthesizes audio via ElevenLabs, uploads audio to Google Cloud Storage, saves enriched alerts to BigQuery, and finally notifies users via voice calls (Twilio).
![vitalwatch-thumbnail](https://github.com/user-attachments/assets/f276c987-281c-4c80-91af-59b96b419dfe)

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

- Input: wearable alerts are produced to a Kafka topic (configurable; examples in code include `wearable.raw.http` and `wearable.alerts.http`)
- LLM Service: consumes raw alerts, calls Vertex AI Gemini to analyze and personalize messages, and publishes enriched records to `wearable.text`
- Audio Service: consumes `wearable.text`, generates audio via ElevenLabs, uploads to GCS, publishes metadata to `wearable.audio`, and saves the final record to BigQuery
- Call Service: consumes `wearable.audio` and triggers Twilio voice calls with signed audio URLs
- Dashboard: Streamlit app (in `dashboard/`) queries BigQuery and shows alert history and vitals

---

## 📁 Repository layout

- `service/` 🔧 — Backend services and utilities (intended for deployment on Cloud Run):
  - `main.py` — Entrypoint that runs three in-process Kafka services (LLM analysis, audio generation, call notifications) for local testing or simple deployments.
  - `producer.py` — Simple Kafka producer to simulate wearable events (`wearable.raw.http`). Helpful for local testing.
  - `get_signed_url.py` — Utility to generate short-lived signed GCS URLs for private audio files.
  - `notifications.py` — Twilio integration to make voice calls and play audio via signed URLs.
  - `save_alert.py` — BigQuery helper to persist enriched alerts to the `alert_history` table.
  - `deploy.sh`, `Dockerfile` — scripts and container configuration for building and deploying the service to Cloud Run.
  - `requirements.txt`, `user_data.json` — Python deps and sample user data used by services.

- `dashboard/` 🖥️ — Frontend Streamlit app (can be deployed to Cloud Run):
  - `app.py` — Streamlit dashboard that queries BigQuery and shows vitals, trend charts, and recent alerts.
  - `user.json` — Sample user metadata used by the dashboard for display and personalization.
  - `Dockerfile`, `deploy.sh`, `requirements.txt` — container and deployment scripts for Cloud Run.

- `assets/` — Images and demo assets used in this README.
- Top-level:
  - `README.md` — This file

> Notes:
> - Configuration for Kafka topics and credentials, ElevenLabs and Twilio API keys, Google credentials, and other secrets are currently in plaintext placeholders in the code for convenience; prefer environment variables or Secret Manager in production.
> - The dashboard generates signed URLs for private audio files using a `key.json` service account file located in the `dashboard/` directory (or via default application credentials).

---

## Topics & Config

- Kafka topics used (examples in code):
  - `wearable.raw.http` — producer simulator (see `service/producer.py`)
  - `wearable.alerts.http` — consumed by the LLM service in `service/main.py` (configure to match your producer)
  - `wearable.text` — LLM analysis outputs
  - `wearable.audio` — audio metadata outputs consumed by the call service

- Where to configure:
  - Kafka bootstrap servers, SASL username/password: set them in `service/main.py` or replace with environment variables.
  - `ELEVENLABS_API_KEY`, `ELEVENLABS_VOICE_ID`, `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM_NUMBER`, and GCP project/bucket names are configured in code and should be provided via environment variables or a secure secrets store in production.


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
- Provide Google credentials via a service account JSON file (or Application Default Credentials). For local testing you can either:
  - place a `key.json` at the repo root and set `GOOGLE_APPLICATION_CREDENTIALS=./key.json`, or
  - place `dashboard/key.json` for the Streamlit dashboard (it looks for `dashboard/key.json` by default), or
  - use ADC (e.g., `gcloud auth application-default login`).
  In production, prefer Secret Manager / environment variables rather than committing keys to disk.
- Edit `main.py` and/or set environment variables for Kafka and API keys:
  - `BOOTSTRAP_SERVERS`, `KAFKA_API_KEY`, `KAFKA_API_SECRET`
  - `ELEVENLABS_API_KEY`, `ELEVENLABS_VOICE_ID`
  - `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM_NUMBER`
  - Optionally set `GOOGLE_CLOUD_REGION` (defaults to `us-east1` in code)
- Populate `user_data.json` (sample users) so LLM has context for personalized messages

> Note: Some values are currently defined as placeholders in `main.py` for convenience — consider using environment variables or a separate config in production.

---

## ▶️ Running Locally

- Start all backend services (LLM analysis, audio generation, call notifications) locally for testing:

```bash
python service/main.py
```

This will start three service threads (LLM, audio, call) that consume and produce Kafka messages as configured.

- Run a producer simulator to generate test wearable events:

```bash
python service/producer.py
```

- Test other utilities individually:
  - Generate a signed GCS URL: `python service/get_signed_url.py` (edit blob name in the `__main__` block)
  - Test Twilio call flow: `python service/notifications.py` (replace the test number and credentials in the `__main__` block)
  - Test BigQuery save: `python service/save_alert.py` (uses `__main__` example)

- Run the dashboard (Streamlit):

```bash
streamlit run dashboard/app.py --server.port 8080 --server.address 0.0.0.0 --server.enableWebsocketCompression=false --server.enableCORS=false
```

Notes:
- The dashboard expects a `key.json` service account in `dashboard/` (or valid application default credentials) for signed URL generation.
- Ensure Kafka topics and credentials are configured (either in code or via environment variables) before starting services.


---

## 🐳 Docker / Deployment

Both the `service/` and `dashboard/` folders include a `Dockerfile` and a `deploy.sh` for container builds and Cloud Run deployments.

- Build and run locally (example for each component):

```bash
# From repo root, build service container
docker build -t vital-watch-service -f service/Dockerfile service/
# Build dashboard container
docker build -t vital-watch-dashboard -f dashboard/Dockerfile dashboard/

# Run locally (pass credentials as env vars or mount files)
docker run -p 8080:8080 --env GOOGLE_APPLICATION_CREDENTIALS=/app/key.json -v $(pwd)/dashboard/key.json:/app/key.json vital-watch-dashboard
```

- Deploy to Cloud Run (example using the provided scripts):

```bash
# Deploy backend services
cd service && ./deploy.sh
# Deploy dashboard
cd ../dashboard && ./deploy.sh
```

- gcloud CLI example (manual):

```bash
gcloud run deploy vital-watch-service --image gcr.io/$PROJECT_ID/vital-watch-service --region us-east1 --set-env-vars "KEY=VALUE" --platform managed
```

Tips:
- Update the `deploy.sh` scripts with your project, region, and service names before running.
- Ensure sensitive values (Kafka creds, ElevenLabs, Twilio, GCP keys) are provided via Cloud Run environment variables or Secret Manager rather than hard-coding them.
- Confirm IAM permissions (Storage, BigQuery) for the service account used by Cloud Run.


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
