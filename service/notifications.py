import asyncio
import html

from twilio.rest import Client

from get_signed_url import generate_signed_url

TWILIO_ACCOUNT_SID = "<your_twilio_account_sid>"
TWILIO_AUTH_TOKEN = "<your_twilio_auth_token>"
TWILIO_FROM_NUMBER = "<your_twilio_from_number>"  # Twilio number


client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)

async def make_voice_call(audio_url: str, to_number: str):
    """Makes a voice call using Twilio and plays an audio file."""
    if not audio_url or not to_number:
        print("⚠️ Audio URL or 'to_number' is empty, skipping call.", flush=True)
        return
    blob_name = audio_url.split("/")[-1]
    signed_url = generate_signed_url("ai-catalyst-audio", blob_name)
    escaped_url = html.escape(signed_url, quote=True)
    try:
        twiml = f'<Response><Play>{escaped_url}</Play></Response>'
        call = client.calls.create(
            twiml=twiml,
            from_=TWILIO_FROM_NUMBER,
            to=to_number
        )
        print(f"✅ Call initiated successfully to {to_number}! SID: {call.sid}", flush=True)
    except Exception as e:
        print(f"❌ Error making call: {e}", flush=True)

if __name__ == "__main__":
    # This block allows you to test the make_voice_call function directly
    test_to_number = "<your_test_phone_number>"  # IMPORTANT: Replace with a valid test phone number
    test_audio_url = "https://storage.googleapis.com/ai-catalyst-audio/p1_20251226_224551.mp3"

    asyncio.run(make_voice_call(test_audio_url, test_to_number))