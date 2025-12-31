from google.cloud import bigquery
from datetime import datetime
import json

# Initialize BigQuery client (add near top with other clients)
bq_client = bigquery.Client()
BQ_TABLE_ID = "ai-partner-catalyst-481901.vital_watch.alert_history"

def save_alert_to_bigquery(
    alert_id: str,
    user_id: str,
    heart_rate: int,
    alert_type: str,
    llm_advice_user: str,
    llm_advice_family: str,
    audio_url: str = None,
    timestamp: datetime = None
):
    """
    Save processed alert to BigQuery alert_history table.
    
    Args:
        alert_id: Unique alert identifier
        user_id: Patient/user identifier
        heart_rate: Heart rate value that triggered alert
        alert_type: Type of alert (e.g., "HIGH_HEART_RATE", "LOW_HEART_RATE")
        llm_advice_user: LLM-generated advice for the patient
        llm_advice_family: LLM-generated advice for family members
        audio_url: GCS URL of the generated audio file
        timestamp: Alert timestamp (defaults to now if not provided)
    """
    
    # Use current time if timestamp not provided
    if timestamp is None:
        timestamp = datetime.utcnow()
    
    # Prepare row data matching your BigQuery schema
    row_to_insert = {
        "time_stamp": timestamp.isoformat(),  # BigQuery TIMESTAMP format
        "alert_id": alert_id,
        "heart_rate": heart_rate,
        "alert_type": alert_type,
        "llm_advice_user": llm_advice_user,
        "llm_advice_family": llm_advice_family,
        "audio_url": audio_url if audio_url else None,
        "user_id": user_id,
    }
    
    try:
        # Insert row into BigQuery
        errors = bq_client.insert_rows_json(BQ_TABLE_ID, [row_to_insert])
        
        if errors:
            print(f"❌ BigQuery insert errors: {errors}", flush=True)
            return False
        else:
            print(f"✅ Alert {alert_id} saved to BigQuery", flush=True)
            return True
            
    except Exception as e:
        print(f"❌ BigQuery save failed: {e}", flush=True)
        return False

if __name__ == "__main__":
    # This block allows you to test the save_alert_to_bigquery function directly    
    save_alert_to_bigquery('p1_20251226_224551', 'p1', 166, 'High heart rate', 'Hey John, you have a really high heart rate, please take a sit for sometime and take few deep breaths', 'Hey Jmary, Johj is having a high heart rate fyou might want to check with him.', 'https://storage.cloud.google.com/ai-catalyst-audio/233a2014-d87e-41cf-8f77-d25194ee0c52.mp3?authuser=0', datetime(2025, 12, 30, 19, 58, 13, 231092))