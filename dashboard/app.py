# Run: streamlit run app.py --server.port 8080 --server.address 0.0.0.0 --server.enableWebsocketCompression=false --server.enableCORS=false

import streamlit as st
from google.cloud import bigquery
from google.cloud import storage
from datetime import datetime, timedelta
import time
import os
import pandas as pd
import json
import altair as alt


# Page configuration
st.set_page_config(
    page_title="Vital Watch Dashboard",
    page_icon="🩺",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for better styling
st.markdown("""
    <style>
    .main {
        padding: 0rem 1rem;
    }
    .stMetric {
        background-color: #f0f2f6;
        padding: 15px;
        border-radius: 10px;
    }
    .alert-card {
        background-color: #ffffff;
        padding: 20px;
        border-radius: 10px;
        border-left: 5px solid #ff4b4b;
        margin-bottom: 15px;
        box-shadow: 0 2px 4px rgba(0,0,0,0.1);
    }
    .critical {
        border-left-color: #ff4b4b !important;
    }
    .warning {
        border-left-color: #ffa500 !important;
    }
    .normal {
        border-left-color: #00cc00 !important;
    }
    </style>
""", unsafe_allow_html=True)

# Initialize BigQuery client
@st.cache_resource
def get_bq_client():
    """Initialize and cache BigQuery client"""
    return bigquery.Client()

bq_client = get_bq_client()

# Initialize GCS client
@st.cache_resource
def get_gcs_client():
    """Initialize and cache Google Cloud Storage client"""
    # Construct an absolute path to the key file
    key_path = os.path.join(os.path.dirname(__file__), "key.json")
    try:
        # Use the service account key to enable signing URLs
        return storage.Client.from_service_account_json(key_path)
    except Exception as e:
        st.error(f"Could not load GCS credentials from key.json: {e}. Falling back to default credentials.")
        return storage.Client()

gcs_client = get_gcs_client()

# Configuration
PROJECT_ID = "ai-partner-catalyst-481901"
DATASET_ID = "vital_watch"
TABLE_ID = "alert_history"
FULL_TABLE_ID = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

# Load user data from JSON
@st.cache_data
def load_user_data():
    """Loads user data from the JSON file."""
    # Construct an absolute path to the user.json file
    user_data_path = os.path.join(os.path.dirname(__file__), "user.json")
    try:
        with open(user_data_path, "r") as f:
            return json.load(f)
    except Exception as e:
        st.error(f"Error loading user data from user.json: {e}")
        return {}

user_data = load_user_data()
# Sidebar
st.sidebar.title("🩺 Vital Watch Monitor")
st.sidebar.markdown("---")

# User selection (you can expand this to query from patient table)
user_options = {
    "All Patients": None,
    "Patient 1 (John Doe)": "p1",
    "Patient 2 (Emily Smith)": "p2",
    "Patient 3 (David Johnson)": "p3",
    "Patient 4 (Maria Garcia)": "p4",
}

selected_user = st.sidebar.selectbox(
    "Select Patient",
    options=list(user_options.keys())
)

user_id = user_options[selected_user]

# Time range filter
time_range = st.sidebar.selectbox(
    "Time Range",
    ["Last 1 Hour", "Last 6 Hours", "Last 24 Hours", "Last 7 Days", "Last 30 Days"]
)

time_mapping = {
    "Last 1 Hour": 1,
    "Last 6 Hours": 6,
    "Last 24 Hours": 24,
    "Last 7 Days": 168, # 7 * 24
    "Last 30 Days": 720 # 30 * 24
}

hours_back = time_mapping[time_range]

# Auto-refresh toggle
auto_refresh = st.sidebar.checkbox("Auto-refresh (10s)", value=True)

# Manual refresh button
if st.sidebar.button("🔄 Refresh Now"):
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.caption(f"Last updated: {datetime.now().strftime('%I:%M:%S %p')}")

# Query functions
@st.cache_data(ttl=5)  # Cache for 5 seconds for freshness
def get_latest_vitals(user_id=None, hours_back=1):
    """Get the most recent vital signs"""
    conditions = []
    if user_id:
        conditions.append(f"user_id = '{user_id}'")
    if hours_back:
        conditions.append(f"time_stamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours_back} HOUR)")
    
    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""
    
    query = f"""
        SELECT 
            user_id,
            heart_rate,
            alert_type,
            DATETIME(time_stamp, "America/Los_Angeles") as time_stamp,
            llm_advice_user,
            audio_url
        FROM `{FULL_TABLE_ID}`
        {where_clause}
        ORDER BY time_stamp DESC
        LIMIT 1
    """
    
    try:
        df = bq_client.query(query).to_dataframe()
        return df.iloc[0] if not df.empty else None
    except Exception as e:
        st.error(f"Error fetching vitals: {e}")
        return None

@st.cache_data(ttl=10)
def get_alerts(user_id=None, hours_back=None, limit=50):
    """Get recent alerts with filters"""
    conditions = []
    
    if user_id:
        conditions.append(f"user_id = '{user_id}'")
    
    if hours_back:
        conditions.append(f"time_stamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours_back} HOUR)")
    
    where_clause = "WHERE " + " AND ".join(conditions) if conditions else ""
    
    query = f"""
        SELECT 
            DATETIME(time_stamp, "America/Los_Angeles") as time_stamp,
            alert_id,
            user_id,
            heart_rate,
            alert_type,
            llm_advice_user,
            llm_advice_family,
            audio_url
        FROM `{FULL_TABLE_ID}`
        {where_clause}
        ORDER BY time_stamp DESC
        LIMIT {limit}
    """
    
    try:
        df = bq_client.query(query).to_dataframe()
        return df
    except Exception as e:
        st.error(f"Error fetching alerts: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=60)
def get_heart_rate_history(user_id=None, hours_back=24):
    """Get heart rate trend data"""
    where_clause = f"WHERE user_id = '{user_id}'" if user_id else ""
    
    if hours_back:
        time_filter = f"time_stamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours_back} HOUR)"
        where_clause = where_clause + " AND " + time_filter if where_clause else "WHERE " + time_filter
    
    query = f"""
        SELECT 
            DATETIME(time_stamp, "America/Los_Angeles") as time_stamp,
            heart_rate,
            alert_type
        FROM `{FULL_TABLE_ID}`
        {where_clause}
        ORDER BY time_stamp ASC
    """
    
    try:
        df = bq_client.query(query).to_dataframe()
        return df
    except Exception as e:
        st.error(f"Error fetching heart rate history: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=10)
def get_stats(user_id=None, hours_back=24):
    """Get summary statistics"""
    where_clause = f"WHERE user_id = '{user_id}'" if user_id else ""
    
    if hours_back:
        time_filter = f"time_stamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours_back} HOUR)"
        where_clause = where_clause + " AND " + time_filter if where_clause else "WHERE " + time_filter
    
    query = f"""
        SELECT 
            APPROX_COUNT_DISTINCT(alert_id) as total_alerts,
            AVG(heart_rate) as avg_heart_rate,
            MAX(heart_rate) as max_heart_rate,
            MIN(heart_rate) as min_heart_rate,
            COUNTIF(alert_type LIKE '%HIGH%') as high_alerts,
            COUNTIF(alert_type LIKE '%LOW%') as low_alerts
        FROM `{FULL_TABLE_ID}`
        {where_clause}
    """
    
    try:
        df = bq_client.query(query).to_dataframe()
        return df.iloc[0] if not df.empty else None
    except Exception as e:
        st.error(f"Error fetching stats: {e}")
        return None

@st.cache_data(ttl=300) # Cache for 5 minutes
def get_signed_url(gcs_uri):
    """Generates a signed URL for a GCS object."""
    if not gcs_uri:
        return None
    try:
        if gcs_uri.startswith("gs://"):
            bucket_name, blob_name = gcs_uri.replace("gs://", "").split("/", 1)
        elif gcs_uri.startswith("https://storage.googleapis.com/"):
            bucket_name, blob_name = gcs_uri.replace("https://storage.googleapis.com/", "").split("/", 1)
        else:
            return None # Not a GCS URL we can sign

        bucket = gcs_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        # Generate a signed URL that is valid for 10 minutes
        signed_url = blob.generate_signed_url(expiration=timedelta(minutes=10))
        return signed_url
    except Exception as e:
        st.error(f"Error generating signed URL: {e}")
        return None

# Main dashboard
st.title("🩺 Vital Watch Live Monitor")
st.markdown(f"### {selected_user} - {time_range}")

# Fetch data
latest_vitals = get_latest_vitals(user_id, hours_back)
alerts_df = get_alerts(user_id, hours_back)
stats = get_stats(user_id, hours_back)

# Top metrics row
if latest_vitals is not None:
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        hr = latest_vitals['heart_rate']
        hr_status = "🔴" if hr > 120 or hr < 50 else "🟢"
        st.metric(
            label="💓 Latest Heart Rate",
            value=f"{hr:.0f} bpm",
            delta=f"{hr_status} {latest_vitals['alert_type']}"
        )
    
    with col2:
        time_ago = (datetime.now() - latest_vitals['time_stamp']).total_seconds() / 60
        st.metric(
            label="⏱️ Last Update",
            value=f"{int(time_ago)} min ago",
            delta=latest_vitals['user_id']
        )
    
    with col3:
        if stats is not None:
            st.metric(
                label="📊 Total Alerts",
                value=f"{int(stats['total_alerts'])}",
                delta=f"Avg: {stats['avg_heart_rate']:.0f} bpm"
            )
    
    with col4:
        if stats is not None:
            high_count = int(stats['high_alerts'])
            low_count = int(stats['low_alerts'])
            st.metric(
                label="⚠️ Alert Types",
                value=f"High: {high_count}",
                delta=f"Low: {low_count}"
            )
else:
    st.warning("No recent data available")

st.markdown("---")

# Heart rate trend chart
if not alerts_df.empty and len(alerts_df) > 1:
    st.subheader("📈 Heart Rate Trend")
    
    hr_history = get_heart_rate_history(user_id, hours_back)
    
    if not hr_history.empty:
        # Prepare chart data
        hr_history['time_stamp'] = pd.to_datetime(hr_history['time_stamp'])
        # Ensure heart_rate is numeric, coercing errors to NaN
        hr_history['heart_rate'] = pd.to_numeric(hr_history['heart_rate'], errors='coerce')
        hr_history = hr_history.dropna(subset=['heart_rate']) # Remove rows where conversion failed
        
        # Create the main line chart
        line = alt.Chart(hr_history).mark_line().encode(
            x=alt.X('time_stamp:T', title='Time'),
            y=alt.Y('heart_rate:Q', title='Heart Rate (bpm)'),
            tooltip=[
                alt.Tooltip('time_stamp:T', title='Time', format='%Y-%m-%d %I:%M %p'),
                alt.Tooltip('heart_rate:Q', title='Heart Rate', format='.0f')
            ]
        ).interactive()

        # Create a dataframe for the threshold lines
        thresholds = pd.DataFrame([
            {'threshold': 60, 'label': 'Low Threshold'},
            {'threshold': 160, 'label': 'High Threshold'}
        ])

        # Create the horizontal rule lines
        rules = alt.Chart(thresholds).mark_rule(color='red', strokeDash=[3,3]).encode(
            y='threshold:Q'
        )

        # Create text labels for the rules
        text = rules.mark_text(
            align='left',
            baseline='bottom',
            dx=5,
            dy=-5,
            color='red'
        ).encode(
            text=alt.value('Threshold')
        )

        # Combine the charts and render
        st.altair_chart(line + rules, use_container_width=True)
        
        # Show reference lines
        col1, col2 = st.columns(2)
        col1.caption("🟢 Normal Range: 60-100 bpm (example)")
        col2.caption("🔴 Dotted lines show alert thresholds at 60 and 160 bpm")
    
    st.markdown("---")

# Recent Alerts Section
st.subheader("🚨 Recent Alerts")

if not alerts_df.empty:
    # Show count
    st.caption(f"Showing {len(alerts_df)} alert(s)")
    
    for idx, row in alerts_df.iterrows():
        # Determine severity color
        hr = row['heart_rate']
        if hr > 140 or hr < 45:
            severity_class = "critical"
            severity_emoji = "🔴"
            severity_text = "CRITICAL"
        elif hr > 120 or hr < 50:
            severity_class = "warning"
            severity_emoji = "🟡"
            severity_text = "WARNING"
        else:
            severity_class = "normal"
            severity_emoji = "🟢"
            severity_text = "NORMAL"
        
        # Get patient name from user_data
        patient_id = row['user_id']
        patient_name = user_data.get(patient_id, {}).get('name', patient_id)

        # Create alert card
        with st.container():
            st.markdown(f"""
                <div class="alert-card {severity_class}">
                    <h4>{severity_emoji} {row['alert_type']} - {severity_text}</h4>
                    <p><strong>Time:</strong> {row['time_stamp'].strftime('%Y-%m-%d %I:%M:%S %p')}</p>
                    <p><strong>Patient:</strong> {patient_name}</p>
                    <p><strong>Heart Rate:</strong> {row['heart_rate']:.0f} bpm</p>
                </div>
            """, unsafe_allow_html=True)
            
            # Show LLM advice in expandable section
            with st.expander("📋 AI Analysis & Advice"):
                col1, col2 = st.columns(2)
                
                with col1:
                    st.markdown("**👤 Advice for Patient:**")
                    st.info(row['llm_advice_user'] if pd.notna(row['llm_advice_user']) else "No advice generated")
                
                with col2:
                    st.markdown("**👨‍👩‍👧 Advice for Family:**")
                    st.info(row['llm_advice_family'] if pd.notna(row['llm_advice_family']) else "No advice generated")
                
                # Audio player
                if pd.notna(row['audio_url']) and row['audio_url']:
                    st.markdown("**🔊 Generated Audio Message:**")
                    try:
                        # Handle both GCS URLs and HTTP URLs
                        audio_url = row['audio_url']
                        signed_url = get_signed_url(audio_url)
                        if signed_url:
                            st.audio(signed_url)
                        else:
                            st.caption(f"Audio stored at: {audio_url}")
                            st.warning("⚠️ Could not generate a playable URL.")
                    except Exception as e:
                        st.error(f"Could not load audio: {e}")
                else:
                    st.caption("🔇 No audio available for this alert")
            
            st.markdown("<br>", unsafe_allow_html=True)
else:
    st.info("No alerts found for the selected criteria")

# Footer info
st.markdown("---")
st.caption("Built with Streamlit + BigQuery")
