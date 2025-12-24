import sys
import os
from dotenv import load_dotenv


def main():
    load_dotenv(override=True)

    try:
        from azure.cognitiveservices.speech import SpeechConfig, SpeechRecognizer, AudioConfig
    except Exception as e:
        print("❌ Azure Speech SDK not installed. Install with: pip install azure-cognitiveservices-speech")
        return 1

    key = os.getenv("AZURE_SPEECH_KEY", "").strip()
    region = os.getenv("AZURE_SPEECH_REGION", "").strip()
    language = os.getenv("AZURE_SPEECH_LANGUAGE", "en-US").strip() or "en-US"

    if not key or not region:
        print("❌ Missing AZURE_SPEECH_KEY or AZURE_SPEECH_REGION env vars.")
        return 1

    try:
        speech_config = SpeechConfig(subscription=key, region=region)
        speech_config.speech_recognition_language = language
    except Exception as e:
        print(f"❌ Failed to create SpeechConfig: {e}")
        return 1

    # Optional WAV path: python test_azure_stt.py path/to/audio.wav
    wav_path = sys.argv[1] if len(sys.argv) > 1 else None

    try:
        if wav_path:
            if not os.path.exists(wav_path):
                print(f"❌ Audio file not found: {wav_path}")
                return 1
            audio_config = AudioConfig(filename=wav_path)
            print(f"▶️  Recognizing from file: {wav_path}")
        else:
            audio_config = AudioConfig(use_default_microphone=True)
            print("🎤 Recognizing from default microphone... (speak a short phrase)")

        recognizer = SpeechRecognizer(speech_config=speech_config, audio_config=audio_config)
        result = recognizer.recognize_once()

        if result.reason.name == "RecognizedSpeech":
            print(f"✅ Recognized: {result.text}")
            return 0
        else:
            # Print details for debugging (could be NoMatch, Canceled, etc.)
            print(f"⚠️ Recognition result: {result.reason}")
            if result.cancellation_details:
                print(f"   Details: {result.cancellation_details.reason} - {result.cancellation_details.error_details}")
            return 2

    except Exception as e:
        print(f"❌ Error during recognition: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())


