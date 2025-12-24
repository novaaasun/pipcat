#!/usr/bin/env python3
"""
Simple script to make Maya call your Indian number
"""

import os
from twilio.rest import Client
from dotenv import load_dotenv

load_dotenv()

def call_maya():
    """Make Maya call your Indian number"""
    
    # Your credentials from .env
    account_sid = os.getenv('TWILIO_ACCOUNT_SID')
    auth_token = os.getenv('TWILIO_AUTH_TOKEN')
    twilio_phone = os.getenv('TWILIO_PHONE_NUMBER')
    your_phone = os.getenv('TARGET_PHONE_NUMBER')
    
    print(f"📞 Maya will call {your_phone} from {twilio_phone}")
    
    # You need to provide your ngrok URL
    ngrok_url = input("Enter your ngrok URL (e.g., abc123.ngrok.io): ").strip()
    if not ngrok_url.startswith('http'):
        ngrok_url = f"https://{ngrok_url}"
    
    try:
        client = Client(account_sid, auth_token)
        
        print(f"🌐 Using webhook: {ngrok_url}")
        print(f"📱 Calling {your_phone}...")
        
        call = client.calls.create(
            url=ngrok_url,
            to=your_phone,
            from_=twilio_phone,
            timeout=30
        )
        
        print(f"✅ Call initiated! Call SID: {call.sid}")
        print(f"📞 Maya is calling you now!")
        print("🎯 Answer to talk to Maya about booking an appointment!")
        
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    call_maya()
