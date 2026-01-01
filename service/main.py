import asyncio
import json
import os
import re
import socket
import threading
import uuid

import vertexai
from confluent_kafka import Consumer, Producer
from elevenlabs.client import ElevenLabs
from google.cloud import storage
from vertexai.generative_models import GenerativeModel

from notifications import make_voice_call
from save_alert import save_alert_to_bigquery

# --- Kafka Configuration ---
BOOTSTRAP_SERVERS = "<your_kafka_bootstrap_servers>"
KAFKA_API_KEY = "<your_sasl_username>"
KAFKA_API_SECRET = "<your_sasl_password>"

# --- Topics ---
# Topic for consuming raw wearable alerts
SOURCE_TOPIC = "wearable.alerts.http"
# Topic for LLM analysis results
LLM_TOPIC = "wearable.text"
# Topic for audio generation results
AUDIO_TOPIC = "wearable.audio"

# --- Consumer Group IDs ---
LLM_GROUP_ID = "llm-response-service-group"
AUDIO_GROUP_ID = "audio-generation-service-group"
CALL_GROUP_ID = "call-notification-service-group"

# --- Vertex AI Gemini Configuration ---
# Please replace with your Project ID
GCP_REGION = os.environ.get("GOOGLE_CLOUD_REGION", "us-east1")
vertexai.init(project="ai-partner-catalyst-481901", location=GCP_REGION)
gemini_model = GenerativeModel("gemini-2.5-flash-lite")
print(f"✅ Vertex AI initialized in region: {GCP_REGION}", flush=True)

# --- ElevenLabs and GCS Configuration ---
ELEVENLABS_API_KEY = "<your_elevenlabs_api_key>" # Please replace with your ElevenLabs API Key
GCS_BUCKET_NAME = "ai-catalyst-audio"  # GCS bucket for audio files
ELEVENLABS_VOICE_ID = "<your_elevenlabs_voice_id>" # A default voice, you can change it

# --- Load User Data ---
try:
    with open("user_data.json", "r") as f:
        user_data = json.load(f)
except FileNotFoundError:
    print("⚠️  `user_data.json` not found. LLM will have less context.", flush=True)
    user_data = {}


def generate_llm_response(alert_data: dict, user_info: dict) -> dict:
    """
    Sends alert data to Gemini for analysis and returns a structured JSON response.
    """
    user_name = user_info.get("name", "there")
    prompt = f"""You are a health assistant for elderly care monitoring.

    An alert has been detected for a patient with the following details:
    {json.dumps(user_info, indent=2)}
    Alert data: {json.dumps(alert_data, indent=2)}

    Provide:
    1. Severity assessment (1-5, where 5 is critical)
    2. A calm, reassuring message for the elderly patient, addressing them as {user_name} (simple language)
    3. A notification message for family members (more technical)
    4. Recommended immediate actions to be done by the user (simple language)

    Respond in JSON format with keys: severity, patient_message, family_message, actions"""

    try:
        response = gemini_model.generate_content(prompt)
        print(f"🤖 RAW LLM Response: {response.text}", flush=True)

        # Use regex to extract the JSON object from the model's response
        json_match = re.search(r'\{.*\}', response.text, re.DOTALL)
        if json_match:
            return json.loads(json_match.group())

        print("⚠️  Could not find a valid JSON object in the LLM response.", flush=True)
        return {"error": "Failed to parse JSON from LLM response", "raw_response": response.text}
    except Exception as e:
        print(f"❌ LLM Error: {e}", flush=True)
        return {"error": str(e)}


def llm_response_service():
    """
    Kafka service to consume alerts, generate LLM responses, and produce them to a new topic.
    """
    # --- Kafka Client Configurations ---
    consumer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": KAFKA_API_KEY,
        "sasl.password": KAFKA_API_SECRET,
        "group.id": LLM_GROUP_ID,
        "auto.offset.reset": "latest",
    }

    producer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": KAFKA_API_KEY,
        "sasl.password": KAFKA_API_SECRET,
        "client.id": socket.gethostname(),
    }

    consumer = Consumer(consumer_conf)
    producer = Producer(producer_conf)
    consumer.subscribe([SOURCE_TOPIC])

    print(f"🚀 LLM Response Service started. Consuming from '{SOURCE_TOPIC}'...", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"CONSUMER_ERROR: {msg.error()}", flush=True)
                continue

            try:
                raw_message = msg.value().decode('utf-8')
                alert_data = json.loads(raw_message)
                print(f"📥 Received alert: {json.dumps(alert_data, indent=2)}", flush=True)

                # --- Step 1: Create the base alert record ---
                alert_id = str(uuid.uuid4())
                user_id = alert_data.get("device_id")
                alert_record = {
                    "alert_id": alert_id,
                    "user_id": user_id,
                    "heart_rate": alert_data.get("heart_rate"),
                    "alert_type": alert_data.get("alert_type", "UNKNOWN"),
                }

                # --- Step 2: Generate LLM analysis ---
                user_info = user_data.get(user_id, {})
                llm_analysis = generate_llm_response(alert_data, user_info)
                print(f"✨ LLM Analysis: {json.dumps(llm_analysis, indent=2)}", flush=True)

                # --- Step 3: Enrich the record and perform a quality gate check ---
                patient_message = llm_analysis.get("patient_message")
                if not patient_message:
                    print(f"⚠️ LLM analysis for alert {alert_id} is missing 'patient_message'. Halting pipeline for this alert.", flush=True)
                    continue # Stop processing this message and get the next one

                alert_record["llm_advice_user"] = patient_message
                alert_record["llm_advice_family"] = llm_analysis.get("family_message")

                # --- Step 4: Prepare and send message for the next service ---
                # The entire enriched record is sent forward.

                # Produce the result to the destination topic
                producer.produce(
                    LLM_TOPIC,
                    key=user_id,
                    value=json.dumps(alert_record)
                )
                producer.flush()
                print(f"📤 Sent analysis to topic '{LLM_TOPIC}'", flush=True)

            except json.JSONDecodeError:
                print(f"⚠️  Non-JSON message received: {msg.value().decode('utf-8')}", flush=True)
            except Exception as e:
                print(f"❌ Processing error: {e}", flush=True)

    except KeyboardInterrupt:
        print("🛑 Service stopped by user.")
    finally:
        consumer.close()


def generate_and_upload_audio_sync(text: str, alert_id: str) -> str | None:
    """
    Generates audio from text using ElevenLabs, uploads to GCS, and returns the public URL.
    """
    if not all([text, alert_id, ELEVENLABS_API_KEY, GCS_BUCKET_NAME]):
        print("⚠️  Missing configuration for audio generation. Skipping.", flush=True)
        return None

    try:
        client = ElevenLabs(
            api_key=ELEVENLABS_API_KEY
        )

        response = client.text_to_speech.convert(
            text=text,
            voice_id=ELEVENLABS_VOICE_ID,
            model_id="eleven_multilingual_v2",
            output_format="mp3_44100_128",
        )

        # Join the streamed audio chunks into a single bytes object
        audio_data = b"".join([chunk for chunk in response if chunk])

        storage_client = storage.Client()
        bucket = storage_client.bucket(GCS_BUCKET_NAME)
        blob_name = f"{alert_id}.mp3"
        blob = bucket.blob(blob_name)
        blob.upload_from_string(audio_data, content_type="audio/mpeg")

        audio_url = blob.public_url
        print(f"✅ Successfully uploaded audio to {audio_url}", flush=True)
        return audio_url

    except Exception as e:
        print(f"❌ Error in audio generation/upload: {e}", flush=True)
    return None


# --- Placeholder functions for subsequent services in the pipeline ---

def audio_generation_service():
    """Consumes from wearable.text, generates audio, and produces to wearable.audio."""
    consumer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": KAFKA_API_KEY,
        "sasl.password": KAFKA_API_SECRET,
        "group.id": AUDIO_GROUP_ID,
        "auto.offset.reset": "latest",
    }

    producer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": KAFKA_API_KEY,
        "sasl.password": KAFKA_API_SECRET,
        "client.id": socket.gethostname(),
    }

    consumer = Consumer(consumer_conf)
    producer = Producer(producer_conf)
    consumer.subscribe([LLM_TOPIC])

    print(f"🚀 Audio Generation Service started. Consuming from '{LLM_TOPIC}'...", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"CONSUMER_ERROR: {msg.error()}", flush=True)
                continue

            try:
                # The message now contains the progressively built alert_record
                alert_record = json.loads(msg.value().decode('utf-8'))
                alert_id = alert_record.get("alert_id")
                user_id = alert_record.get("user_id")
                patient_message = alert_record.get("llm_advice_user")

                print(f"📥 Received enriched alert record '{alert_id}' for audio generation", flush=True)

                if not patient_message:
                    print(f"⚠️ No patient message found for alert '{alert_id}'. Skipping audio generation.", flush=True)
                    continue

                # --- Step 1: Generate audio and enrich the record ---
                audio_url = generate_and_upload_audio_sync(patient_message, alert_id)
                alert_record["audio_url"] = audio_url

                # --- Step 2: Save the final, complete record to BigQuery ---
                save_alert_to_bigquery(
                    alert_id=alert_record.get("alert_id"),
                    user_id=alert_record.get("user_id"),
                    heart_rate=alert_record.get("heart_rate"),
                    alert_type=alert_record.get("alert_type"),
                    llm_advice_user=alert_record.get("llm_advice_user"),
                    llm_advice_family=alert_record.get("llm_advice_family"),
                    audio_url=alert_record.get("audio_url")
                )

                # --- Step 3: Prepare and send message for the next service ---
                if audio_url:
                    user_info = user_data.get(user_id, {})
                    user_contact = user_info.get("user_contact")

                    output_payload = {
                        "alert_id": alert_id,
                        "device_id": user_id,
                        "user_contact": user_contact,
                        "audio_url": audio_url
                    }

                    producer.produce(AUDIO_TOPIC, key=alert_id, value=json.dumps(output_payload))
                    producer.flush()
                    print(f"📤 Sent audio details to topic '{AUDIO_TOPIC}'", flush=True)

            except Exception as e:
                print(f"❌ Processing error in audio service: {e}", flush=True)
    finally:
        consumer.close()

def sms_notification_service():
    """Consumes from wearable.text, sends SMS, and could produce to a new topic."""
    print("sms_notification_service is not yet implemented.")
    pass

def call_notification_service():
    """Consumes from wearable.audio and initiates a voice call to the user."""
    consumer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": KAFKA_API_KEY,
        "sasl.password": KAFKA_API_SECRET,
        "group.id": CALL_GROUP_ID,
        "auto.offset.reset": "latest",
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([AUDIO_TOPIC])

    print(f"🚀 Call Notification Service started. Consuming from '{AUDIO_TOPIC}'...", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"CONSUMER_ERROR: {msg.error()}", flush=True)
                continue

            try:
                message_data = json.loads(msg.value().decode('utf-8'))
                alert_id = message_data.get("alert_id")
                audio_url = message_data.get("audio_url")
                user_contact = message_data.get("user_contact")

                print(f"📥 Received audio details for alert '{alert_id}'", flush=True)

                if not all([audio_url, user_contact]):
                    print(f"⚠️ Missing audio_url or user_contact for alert '{alert_id}'. Skipping call.", flush=True)
                    continue

                # Format number for Twilio (e.g., +1XXXXXXXXXX)
                # This assumes US numbers. Adjust if necessary.
                to_number = f"+1{''.join(filter(str.isdigit, user_contact))}"

                # Since make_voice_call is async, we run it in a new event loop.
                asyncio.run(make_voice_call(audio_url, to_number))

            except Exception as e:
                print(f"❌ Processing error in call service: {e}", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    # Start each service in its own thread
    llm_service_thread = threading.Thread(target=llm_response_service, daemon=True)
    audio_service_thread = threading.Thread(target=audio_generation_service, daemon=True)
    call_service_thread = threading.Thread(target=call_notification_service, daemon=True)

    llm_service_thread.start()
    audio_service_thread.start()
    call_service_thread.start()

    # Keep the main thread alive to allow the daemon thread to run.
    try:
        while True:
            # The join() will block, so we check is_alive in a loop
            if not all([llm_service_thread.is_alive(), audio_service_thread.is_alive(), call_service_thread.is_alive()]):
                print("A service thread has stopped. Exiting.")
                break
            # Sleep for a bit to prevent a busy-wait loop
            threading.Event().wait(1)
    except KeyboardInterrupt:
        print("\nShutting down main thread.")
