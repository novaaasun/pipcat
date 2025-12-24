#!/usr/bin/env python3
"""
Script to make Maya call your Indian phone number using Twilio
"""

import os
from twilio.rest import Client
from dotenv import load_dotenv

load_dotenv()

def make_call_to_india():
    """Make an outbound call from Maya to your Indian number"""
    
    # Twilio credentials (you'll need to add these to .env)
    account_sid = os.getenv('TWILIO_ACCOUNT_SID')
    auth_token = os.getenv('TWILIO_AUTH_TOKEN')
    twilio_phone = os.getenv('TWILIO_PHONE_NUMBER')  # Your Twilio number
    your_phone = os.getenv('TARGET_PHONE_NUMBER')    # Your Indian number
    
    if not all([account_sid, auth_token, twilio_phone, your_phone]):
        print("❌ Missing Twilio credentials in .env file!")
        print("Please add:")
        print("TWILIO_ACCOUNT_SID=your_account_sid")
        print("TWILIO_AUTH_TOKEN=your_auth_token") 
        print("TWILIO_PHONE_NUMBER=+1234567890")  # Your Twilio number
        print("TARGET_PHONE_NUMBER=+91xxxxxxxxxx")  # Your Indian number
        return
    
    try:
        client = Client(account_sid, auth_token)
        
        print(f"📞 Making call from {twilio_phone} to {your_phone}...")
        
        # Get ngrok URL from user input
        ngrok_url = input("Enter your ngrok URL (e.g., https://abc123.ngrok.io): ").strip()
        if not ngrok_url.startswith('http'):
            ngrok_url = f"https://{ngrok_url}"
        
        print(f"🌐 Using webhook URL: {ngrok_url}")
        
        # Make the call - Maya will answer when you pick up
        call = client.calls.create(
            url=ngrok_url,  # Your Maya webhook URL
            to=your_phone,
            from_=twilio_phone,
            timeout=30
        )
        
        print(f"✅ Call initiated! Call SID: {call.sid}")
        print(f"📱 Maya is calling {your_phone}")
        print("🎯 Answer the call to start booking your appointment!")
        
    except Exception as e:
        print(f"❌ Error making call: {e}")

if __name__ == "__main__":
    make_call_to_india()
