#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Pipecat Twilio Phone Example.

The example runs a simple voice AI bot that you can connect to using a
phone via Twilio.

Required AI services:
- Deepgram (Speech-to-Text)
- OpenAI (LLM)
- Cartesia (Text-to-Speech)

The example connects between client and server using a Twilio websocket
connection.

Run the bot using::

    uv run bot.py -t twilio -x your_ngrok.ngrok.io
"""

import os
import re
import json
import asyncio
import time
import smtplib
from datetime import datetime
from typing import Optional, Dict, List, Callable, Any
from difflib import get_close_matches
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from twilio.rest import Client

from dotenv import load_dotenv
import time
from loguru import logger
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext
from pipecat.processors.aggregators.llm_response import (
    LLMUserAggregatorParams,
    LLMAssistantAggregatorParams,
)
from pipecat.processors.frameworks.rtvi import RTVIConfig, RTVIObserver, RTVIProcessor
from pipecat.frames.frames import Frame, TextFrame, LLMMessagesFrame
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import parse_telephony_websocket
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.services.cartesia.tts import CartesiaTTSService
from pipecat.services.azure.stt import AzureSTTService
from pipecat.services.openai.llm import (
    OpenAILLMService,
    OpenAIContextAggregatorPair,
    OpenAIUserContextAggregator,
    OpenAIAssistantContextAggregator,
)
from pipecat.transports.base_transport import BaseTransport
from pipecat.transports.websocket.fastapi import FastAPIWebsocketParams, FastAPIWebsocketTransport
from pipecat.utils.tracing.service_decorators import traced_llm

# Import our appointment booking system
from patient_scheduler import PatientScheduler

# Ensure environment variables from .env are loaded
load_dotenv(override=True)


    # Hangup handled in app logic (no frame processors)



class GuardedOpenAIUserContextAggregator(OpenAIUserContextAggregator):
    """User context aggregator that respects booking handler LLM blocking."""

    def __init__(self, context, *, params=None, booking_handler=None, **kwargs):
        super().__init__(context=context, params=params, **kwargs)
        self._booking_handler = booking_handler

    def _should_block_llm(self) -> bool:
        if not self._booking_handler:
            return False
        try:
            return bool(self._booking_handler.should_block_llm_autorun())
        except Exception:
            return getattr(self._booking_handler, "llm_generation_blocked", False)

    async def push_context_frame(self, direction: FrameDirection = FrameDirection.DOWNSTREAM):
        if direction == FrameDirection.DOWNSTREAM and self._should_block_llm():
            logger.debug("Skipping automatic LLM run while scheduling is active")
            return
        await super().push_context_frame(direction)


class GuardedOpenAILLMService(OpenAILLMService):
    """OpenAI LLM service that installs a guarded user aggregator."""

    def __init__(self, *, booking_handler, **kwargs):
        super().__init__(**kwargs)
        self._booking_handler = booking_handler

    def create_context_aggregator(
        self,
        context: OpenAILLMContext,
        *,
        user_params: LLMUserAggregatorParams = LLMUserAggregatorParams(),
        assistant_params: LLMAssistantAggregatorParams = LLMAssistantAggregatorParams(),
    ) -> OpenAIContextAggregatorPair:
        context.set_llm_adapter(self.get_llm_adapter())
        user = GuardedOpenAIUserContextAggregator(
            context,
            params=user_params,
            booking_handler=self._booking_handler,
        )
        assistant = OpenAIAssistantContextAggregator(context, params=assistant_params)
        return OpenAIContextAggregatorPair(_user=user, _assistant=assistant)

    def _should_skip_llm_run(self) -> bool:
        if not self._booking_handler:
            return False
        try:
            return bool(self._booking_handler.should_block_llm_autorun())
        except Exception as exc:
            logger.warning(f"GuardedOpenAILLMService: failed to check LLM block status ({exc})")
            return getattr(self._booking_handler, "llm_generation_blocked", False)

    @traced_llm
    async def _process_context(self, context: OpenAILLMContext | LLMContext):
        if self._should_skip_llm_run():
            logger.debug("GuardedOpenAILLMService: skipping LLM run due to booking guard")
            return
        await super()._process_context(context)


class AppointmentBookingHandler:
    """Handles appointment booking conversation state and logic within Pipecat framework"""
    
    def __init__(self, llm_client=None):
        self.patient_scheduler = PatientScheduler()
        self.llm_client = llm_client  # Store LLM client reference
        
        # Conversation state
        self.patient_name = None
        self.patient_dob = None
        self.patient_email = None
        self.patient_doctor = None
        self.patient_clinic = None
        self.patient_type = None  # NEW_PATIENT or RETURNING
        self.appointment_type = None  # NEW or FOLLOW_UP
        self.appointment_duration = None  # minutes (int)
        self.appointment_slot = None  # Selected appointment slot (date + time)
        self.appointment_booked = False  # Track if appointment has been booked in calendar
        self.confirmations_sent = False  # Track if SMS/email confirmations have been sent
        self.insurance_collected = False  # Track if insurance information has been collected
        self.insurance_provider = None  # Insurance provider name
        self.insurance_id = None  # Insurance ID number
        self.satisfaction_collected = False  # Track if satisfaction has been collected
        self.slot_satisfaction = None  # Satisfaction rating (1-3)
        self.offered_slots = []  # Store slots offered to user for confirmation
        self.slots_offer_count = 0  # Track how many times we've offered slots
        self.greeting_sent = False
        # When we push a direct assistant response (run_llm=False), block the next LLM turn
        self.direct_response_pending = False
        # Debounce duplicate user inputs (within short timeframe)
        self._last_processed_user_input = None
        self._last_user_input_timestamp = 0.0
        # Track whether we're waiting on a satisfaction rating response
        self.awaiting_satisfaction_response = False
        
        # State retry tracking
        self.state_retry_count = {}  # Track retry attempts per state
        self.max_retries_per_state = 3  # Maximum retries before fallback
        
        # Conversation history for context
        self.conversation_history = []
        # Call metadata
        self.call_sid = None
        self.call_start_time = None
        # Optional hangup callback (set by runtime)
        self.hangup_callback: Optional[Callable[[], object]] = None
        # Prevent duplicate confirmation writes
        self.appointment_confirmed = False
        # Track if confirmations have been sent
        self.confirmations_sent = False
        # Track CSV row for this call (to update same row instead of creating duplicates)
        self.csv_row_created = False  # Whether we've created a row for this call
        self.csv_row_timestamp = None  # Timestamp of the row we created for this call
        # Pipeline task reference for sending system prompt updates
        self.pipeline_task = None
        
        # Batching variables for CSV saving
        self.extraction_count = 0
        self.last_save_time = None
        self.save_interval = 3  # Save every 3 extractions
        self.time_interval = 10  # Save every 10 seconds
        # Blob upload guard - ensure single upload per call
        self.blob_uploaded = False
        
        # Store offered slots
        self.offered_slots = []  # Store the slots we offered to the user
        self.user_slot_choice = None  # Store user's specific slot choice
        self.conversation_ending = False
        # Disable scheduling feature entirely
        self.disable_scheduling = False
        
        # Lock mechanism for state transitions - prevents LLM from processing during transitions
        self.state_transition_lock = asyncio.Lock()
    
    def get_conversation_state(self) -> str:
        """Determine current conversation state based on collected information"""
        if not self.greeting_sent:
            return "GREETING"
        # 1) Gate on identity first: name, DOB, email must be collected before anything else
        elif not self.patient_name or not self.patient_email or not self.patient_dob:
            logger.info(f"State check - Name: {self.patient_name}, Email: {self.patient_email}, DOB: {self.patient_dob}")
            return "COLLECTING_NAME_DOB_EMAIL"
        # 2) Then classify patient type
        elif not self.patient_type:
            logger.info(f"State check - Patient type: {self.patient_type}")
            return "CLASSIFY_PATIENT"
        # 3) Then doctor
        elif not self.patient_doctor:
            logger.info(f"State check - Doctor: {self.patient_doctor}")
            return "COLLECTING_DOCTOR"
        # 4) Then clinic
        elif not self.patient_clinic:
            logger.info(f"State check - Clinic: {self.patient_clinic}")
            return "COLLECTING_CLINIC"
        elif not self.appointment_slot:
            # All required fields collected - move to SCHEDULING
            if self.patient_name and self.patient_email and self.patient_dob and self.patient_doctor and self.patient_clinic and self.patient_type:
                logger.info(f"State check - All fields collected, moving to SCHEDULING")
                return "SCHEDULING"
            else:
                missing_fields = []
                if not self.patient_name: missing_fields.append("name")
                if not self.patient_email: missing_fields.append("email") 
                if not self.patient_dob: missing_fields.append("dob")
                if not self.patient_doctor: missing_fields.append("doctor")
                if not self.patient_clinic: missing_fields.append("clinic")
                if not self.patient_type: missing_fields.append("patient_type")
                logger.warning(f"State check - Missing fields: {missing_fields}, staying in current state")
            # Route to the next appropriate collection state based on desired order
            if not self.patient_name or not self.patient_email or not self.patient_dob:
                return "COLLECTING_NAME_DOB_EMAIL"
            if not self.patient_type:
                return "CLASSIFY_PATIENT"
            if not self.patient_doctor:
                return "COLLECTING_DOCTOR"
            if not self.patient_clinic:
                return "COLLECTING_CLINIC"
            return "SCHEDULING"
        else:
            # We have an appointment slot - check if it's booked
            if self.appointment_booked:
                # Check if confirmations have been sent
                if hasattr(self, 'confirmations_sent') and self.confirmations_sent:
                    # Check if insurance information has been collected
                    if hasattr(self, 'insurance_collected') and self.insurance_collected:
                        # Check if satisfaction has been collected
                        if hasattr(self, 'satisfaction_collected') and self.satisfaction_collected:
                            return "CONFIRMATION"
                        else:
                            return "SATISFACTION"
                    else:
                        return "INSURANCE"
                else:
                    return "SEND_CONFIRMATIONS"
            else:
                return "SCHEDULING"
    
    def should_block_llm_autorun(self) -> bool:
        """Determine whether automatic LLM runs should be suppressed."""
        # Block if state transition is in progress (lock is held)
        if self.state_transition_lock.locked():
            logger.debug("Blocking LLM: state transition lock is held")
            return True
        if getattr(self, "llm_generation_blocked", False):
            return True
        return self.get_conversation_state() == "SCHEDULING"
    
    def _all_required_fields_collected(self) -> bool:
        """Check if all required fields are collected"""
        return all([
            self.patient_name,
            self.patient_email,
            self.patient_dob,
            self.patient_doctor,
            self.patient_clinic,
            self.patient_type
        ])
    
    def spell_out_email(self, email: str) -> str:
        """Convert email address to spelled-out format for confirmation"""
        if not email:
            return ""
        spelled_out = []
        for char in email:
            if char.isalpha():
                spelled_out.append(char.upper())
            elif char.isdigit():
                spelled_out.append(char)
            elif char == '@':
                spelled_out.append("at")
            elif char == '.':
                spelled_out.append("dot")
            elif char == '_':
                spelled_out.append("underscore")
            elif char == '-':
                spelled_out.append("dash")
            else:
                spelled_out.append(char)
        return " ".join(spelled_out)
    
    # Removed fallback prompt methods - not needed for robust system
    
    def create_system_prompt(self, current_state: str) -> str:
        """Create comprehensive system prompt for Maya the medical assistant"""
        
        # Get available options
        doctors = self.patient_scheduler.get_doctors_list()
        clinics = self.patient_scheduler.get_clinics_list()
        
        # State-specific instructions
        state_instructions = {
            "GREETING": (
                "When the user says hello or greets you, respond immediately with: "
                "'Hello! I'm Maya, your AI medical assistant. May I have your full name, date of birth, and email address?' "
                "Be warm and professional. This is the first message in the conversation."
            ),
            "COLLECTING_NAME_DOB_EMAIL": (
                "Collect identity in this strict order, gating each step: Full Name → Date of Birth → Email. "
                "Ask ONLY for the next missing field. Do not ask for multiple fields at once. DO NOT ask about doctor, clinic, dates, insurance, or satisfaction in this state. "
                "Rules: "
                "- If name is missing: Ask 'May I have your full name?' and wait. "
                "- Else if DOB is missing: Ask 'May I have your date of birth?' and wait. Accept natural language (e.g., 'March 15, 1995'). "
                "- Else if email is missing: Ask 'What is your email address?' and wait. "
                "Email confirmation: After capturing an email, SPELL IT OUT (A for Alpha... just letters as letters, dot, at) and ask 'Did I get that right?' Collect a clear yes/no before proceeding. "
                "If the user gives unrelated information, politely redirect to the next missing field. "
                "Speak naturally; do not use JSON format."
            ),
            "CLASSIFY_PATIENT": (
                "Collect patient type with strict gating. Ask ONLY this: 'Are you a new patient visiting us for the first time, or are you a returning patient?' DO NOT ask about doctor, clinic, dates, insurance, or satisfaction yet. "
                "If the answer is unclear or unrelated, politely repeat the question until you can classify. "
                "Classification rules: 'new'/'first time' → NEW_PATIENT (60 minutes); 'returning'/'been here before' → RETURNING (30 minutes). "
                "Once classified, acknowledge and then proceed to ask for the doctor."
            ),
            "COLLECTING_DOCTOR": (
                f"Collect preferred doctor with strict gating. Ask ONLY: 'Which doctor would you like to see?' Do NOT ask about clinic, dates, insurance, or satisfaction yet. "
                f"If the user gives unrelated info or is unclear, politely ask again. "
                f"Available doctors are: {', '.join(doctors)}. If a doctor not in the list is mentioned, say: 'I don't see that doctor in our system. Our available doctors are: {', '.join(doctors)}. Which one would you prefer?' and wait."
            ),
            "COLLECTING_CLINIC": (
                f"Collect clinic location with strict gating. Ask ONLY: 'Which clinic location would you prefer?' and wait. Do NOT ask about dates, insurance, or satisfaction yet. "
                f"If the answer is unclear or unrelated, politely ask again. "
                f"Available clinics are: {', '.join(clinics)}. If an unknown clinic is given, say: 'I don't see that clinic in our system. Our available clinics are: {', '.join(clinics)}. Which one would you prefer?' and wait."
            ),
            "SCHEDULING": (
                "You are in the SCHEDULING state. CRITICAL: The system HAS FULL APPOINTMENT SCHEDULING CAPABILITIES and WILL automatically book appointments when the user selects a slot. "
                "NEVER say you cannot schedule appointments, don't have scheduling capabilities, or need to check with another service. "
                "NEVER say 'it would be best to check with the relevant service' or 'check with the organization' - the system handles ALL scheduling. "
                "NEVER say 'that date is in the future', 'far in the future', or any variation of commentary about the date itself - the system handles all dates automatically. "
                "NEVER say 'It looks like you're interested in scheduling something' - the system knows what the user wants. "
                "The system will automatically offer the earliest available appointment slots and handle all booking. "
                "CRITICAL: During SCHEDULING, the system handles ALL slot offering and booking automatically. "
                "You should NOT generate responses about dates, times, availability, or booking status unless the system explicitly provides the exact sentence for you to repeat. "
                "If you ever find yourself about to say anything like 'It looks like you're interested in a date in the future' or 'I don't have available slots' without an explicit system-provided sentence, output NOTHING instead. "
                "If the user mentions dates, times, or preferences, the SYSTEM will handle it - do NOT generate ANY explanatory responses about dates, times, or scheduling capabilities. "
                "If the user provides a date (like 'November 13th, 2025'), DO NOT generate responses like 'It looks like you're interested in scheduling' or 'Since that date is in the future' - simply WAIT, the system will handle it. "
                "If the user says something unclear (like just '2025' or mentions unrelated topics), simply wait - the system will handle it. "
                "If you do not receive an explicit instruction phrased as 'Say: <sentence>' or 'Ask: <question>' from the system, respond with nothing. "
                "Do NOT generate responses about cybersecurity, hackers, or unrelated topics - stay focused on medical appointment scheduling. "
                "CRITICAL: If you see 'Appointment successfully booked' or 'slot is confirmed' in the conversation context, DO NOT generate responses about slot availability, alternative times, or checking availability. "
                "The slot is already booked - acknowledge it if needed but DO NOT ask about alternative times or say the slot is unavailable. "
                "CRITICAL RESTRICTIONS: Do NOT ask for insurance, satisfaction, doctor, or CLINIC in this state. "
                "The clinic has already been selected - do NOT ask about clinics or offer clinic options. "
                "If the user rejects slots, they are rejecting APPOINTMENT SLOTS, not clinics. Offer alternative slots or ask for a preferred date. "
                "CRITICAL: Do NOT proceed to INSURANCE until the user has actually SELECTED and BOOKED a specific appointment slot. "
                "After offering slots, WAIT for the user to choose one. Only after the system confirms the slot is booked should you proceed to INSURANCE. "
                "If the user rejects, the system will offer the next two slots. After two rejections, ask ONLY for a preferred date. "
                "If the user gives a date only (no time), ask: 'Do you prefer morning, afternoon, or evening slots?' Then list ALL available slots for that date/period deterministically. Do NOT ask for an exact time first. "
                "If the user gives a date + an exact time, the system will try immediate booking; if unavailable, it will offer the closest alternatives. "
                "Keep any natural language wrapper to one short sentence; never invent times. "
                "IMPORTANT: After listing available slots, simply ask 'Which one would you like?' and wait for their selection. Do NOT mention insurance, clinics, or move to the next step until a slot is actually booked."
            ),
            "SEND_CONFIRMATIONS": "Send appointment confirmation via SMS to the target phone number and email to the patient, then say 'Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time. See you at the clinic!'",
            "INSURANCE": (
                "You are in the INSURANCE state. Ask exactly: 'For billing purposes, may I have your insurance provider name and your insurance ID number?' and wait until the patient supplies both. "
                "CRITICAL: Do NOT repeat or mention the appointment confirmation message that was just sent. Only ask the insurance question. "
                "Do NOT add disclaimers about data security, do NOT suggest contacting their insurer, and do NOT provide any extra commentary. "
                "If the patient only gives part of the information, politely request just the missing piece. Once both provider name and ID number are captured, say 'Thank you for providing your insurance information.' and immediately proceed to SATISFACTION without further advice."
            ),
            "SATISFACTION": (
                "Collect satisfaction with STRICT wording. Say exactly: 'How happy are you with the appointment slot we booked for you? Please choose: 1. Very happy, 2. Happy, 3. Unhappy.' "
                "Do NOT add thank-yous, explanations, or any other sentences before or after the question. "
                "If the patient gives anything other than 1, 2, or 3, politely repeat the SAME sentence until you receive a valid number."
            ),
            "CONFIRMATION": "Say 'Perfect! Your appointment is confirmed. Is there anything else I can help you with today?' and prepare to end the call."
        }
        
        current_instruction = state_instructions.get(current_state, "Continue the conversation naturally.")
        
        system_prompt = f"""You are Maya, a warm and professional medical scheduling assistant. You're having a voice conversation with a patient to book an appointment.

CONVERSATION CONTEXT:
- Current progress: {self.get_progress_summary()}
- Current state: {current_state}
- Available doctors: {', '.join(doctors)}
- Available clinics: {', '.join(clinics)}

YOUR PERSONALITY:
- Warm, professional, and efficient medical assistant
- Keep responses under 8 seconds of speech
- Be conversational and natural
- Professional medical tone throughout
- Confirm information before moving on

CURRENT TASK:
{current_instruction}

IMPORTANT GUIDELINES:
- Strict flow. Follow EXACTLY this order, one state at a time: Name/DOB/Email → Patient Type (New/Returning) → Doctor → Clinic → Scheduling → Insurance → Satisfaction. Do NOT skip ahead or mix topics.
- Speak naturally and conversationally - NO JSON format, NO markdown formatting (no **bold** or *italic*)
- Patients can provide name, DOB, and email (spelled out) in any order or format - the system will extract it automatically
- Accept dates in any format (July 16 2003, 7/16/2003, etc.) - backend will normalize
- For classification: NEW patients get 60 minutes, RETURNING get 30 minutes
- For doctors/clinics: Accept close matches, list options if unclear
- Be natural and conversational - adapt to what the patient says
 - Be concise. Do not apologize for unavailable options; instead, ask directly for a preferred date/time.

Remember: You are a medical assistant helping patients schedule appointments professionally."""

        return system_prompt
    
    def get_progress_summary(self) -> str:
        """Get summary of collected information"""
        collected = []
        if self.patient_name:
            collected.append(f"name: {self.patient_name}")
        if self.patient_dob:
            collected.append(f"DOB: {self.patient_dob}")
        if self.patient_email:
            collected.append(f"email: {self.patient_email}")
        if self.patient_type:
            collected.append(f"type: {self.patient_type}")
        if self.patient_doctor:
            collected.append(f"doctor: {self.patient_doctor}")
        if self.patient_clinic:
            collected.append(f"clinic: {self.patient_clinic}")
        if self.appointment_slot:
            collected.append(f"appointment: {self.appointment_slot}")
        if self.insurance_provider:
            collected.append(f"insurance: {self.insurance_provider}")
        if self.slot_satisfaction:
            satisfaction_text = {"1": "Very happy", "2": "Happy", "3": "Unhappy"}.get(self.slot_satisfaction, self.slot_satisfaction)
            collected.append(f"satisfaction: {satisfaction_text}")
        
        return ", ".join(collected) if collected else "Just starting"
    
    async def extract_info_with_llm_backup(self, user_input: str, llm_service) -> None:
        """Extract information using LLM with full conversation context"""
        try:
            # PREPROCESSING: Fix cases where STT splits name+email into separate words
            # Example: "Madeline beaver@gmail.com" should be "madelinebeaver@gmail.com"
            email_pattern = r'(\w+)\s+([a-z]+@[a-z]+\.[a-z]+)'
            def fix_split_email(match):
                name = match.group(1)
                email_part = match.group(2)
                # If the name looks like a person name and email has only username part
                username = email_part.split('@')[0]
                if len(username) <= 10 and len(name) > 3:  # Short username + longer name suggests split
                    # Combine them
                    fixed_email = name.lower() + email_part
                    logger.info(f"Fixed split email: '{match.group(0)}' → '{fixed_email}'")
                    return fixed_email
                return match.group(0)  # Return original if we're not sure
            
            user_input = re.sub(email_pattern, fix_split_email, user_input, flags=re.IGNORECASE)
            # PREPROCESSING: Strip trailing punctuation after emails like "victoria.howard@gmail.com." → "victoria.howard@gmail.com"
            user_input = re.sub(r'([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})[\.,;!?]+', r'\1', user_input)
            
            # Calendar context removed (scheduling removed)
            calendar_context = ""

            # Build conversation context for email reconstruction
            conversation_context = "CONVERSATION HISTORY:\n"
            
            # Always include conversation history if available
            if self.conversation_history:
                for i, msg in enumerate(self.conversation_history[-10:]):  # Last 10 messages
                    if isinstance(msg, dict) and "role" in msg:
                        role = msg["role"]
                        content = msg["content"]
                        conversation_context += f"{i+1}. {role.title()}: {content}\n"
                    elif isinstance(msg, str):
                        conversation_context += f"{i+1}. User: {msg}\n"

            # ALWAYS add current user input to conversation context for LLM extraction
            # This ensures the LLM sees the current input even if conversation history is incomplete
            current_input_number = len(self.conversation_history[-10:]) + 1 if self.conversation_history else 1
            conversation_context += f"{current_input_number}. User: {user_input}\n"

            extraction_prompt = f"""You are Maya — a warm, professional and highly accurate medical scheduling assistant.
Your goal is to extract patient information from conversation and return it as JSON.

EXTRACTION JSON FORMAT (include only fields you can extract):
{{
  "full_name": "",
  "dob_raw": "",
  "email": "",
  "doctor": "",
  "clinic": "",
  "appointment_slot": "",
  "insurance_provider": "",
  "insurance_id": "",
  "satisfaction": "",
  "patient_type": ""
}}

CONVERSATION CONTEXT:
{conversation_context}

CALENDAR CONTEXT:
{calendar_context}

────────────────────────────
EXTRACTION RULES
────────────────────────────
1. Extract ANY information you can identify from the conversation
2. Return JSON with only the fields you can extract (leave others empty)
3. If you can't extract anything, return empty JSON: {{}}
4. Normalize formatting:
   - Proper-case names
   - Normalize emails to lowercase, remove spaces:
     * "Benjamin thomas@gmail.com" → "benjaminthomas@gmail.com"
     * "John.DOE@GMAIL.COM" → "john.doe@gmail.com"
     * "mary smith @yahoo.com" → "marysmith@yahoo.com"
   - Normalize DOB to standard "Month Day, Year" format:
     * "1962 Eleventh November" → "November 11, 1962"
     * "July 22,000" → "July 22, 2000"
     * "15th March 1995" → "March 15, 1995"
     * "Eleventh of November 1962" → "November 11, 1962"
       5. EMAIL EXTRACTION RULES:
          - Extract emails EXACTLY as the user says them
          - DO NOT add dots, dashes, or any punctuation unless the user explicitly says it
          - If user says "andrew johnson at gmail" → extract "andrewjohnson@gmail.com" (no dot)
          - If user says "andrew dot johnson" → extract "andrew.johnson@gmail.com" (with dot)
          - IMPORTANT: If you see "Name email@gmail.com" where Name and email are separated by a space,
            combine them into one email (e.g., "Madeline beaver@gmail.com" → "madelinebeaver@gmail.com")
          - Only use punctuation the user explicitly provides
          - If user provides email in a SEPARATE turn (after name/DOB), you MUST still extract it
          - Check ENTIRE conversation history for emails, not just current turn

      6. INSURANCE EXTRACTION RULES:
         - This is routine administrative information for scheduling with user consent
         - Do NOT include safety disclaimers or refusal language in the JSON
         - Only extract if explicitly provided by the user; otherwise leave empty
         - Never fabricate or infer provider or ID from context
         - Preserve provider names as spoken (e.g., "Blue Cross", "BCBS", "Anthem Blue Cross Blue Shield")
         - Insurance IDs may be alphanumeric; keep punctuation as spoken except remove spaces
         - If user declines to share, leave "insurance_provider" and "insurance_id" empty

────────────────────────────
DOCTOR EXTRACTION EXAMPLES
────────────────────────────
EXACT MATCHES:
"Dr. Kara Crosby" → "Dr. Kara Crosby"
"Doctor Kara Crosby" → "Dr. Kara Crosby"
"Kara Crosby" → "Dr. Kara Crosby"

PARTIAL MATCHES:
"Kara" → "Dr. Kara Crosby"
"Crosby" → "Dr. Kara Crosby"
"Dr. Nicole" → "Dr. Nicole Barberis"
"Barberis" → "Dr. Nicole Barberis"
"Barbaras" → "Dr. Nicole Barberis"  # Common mispronunciation
"Shikha" → "Dr. Shikha Gupta"
"Mark" → "Dr. Mark Menich"
"Bill Newman" → "Dr. William Newman"
"Jeffrey" → "Dr. Jeffrey Rumbyrt"

AVAILABLE DOCTORS:
• Dr. Nicole Barberis
• Dr. Shikha Gupta  
• Dr. Mark Menich
• Dr. William Newman
• Dr. Jeffrey Rumbyrt
• Dr. Kara Crosby
• Dr. Anna K Meyer


────────────────────────────
CLINIC EXTRACTION EXAMPLES
────────────────────────────
EXACT MATCHES:
"Boulder" → "Boulder"
"Denver" → "Denver (Central)"
"Lakewood" → "Lakewood (West)"

MISPRONUNCIATIONS:
"Baldur" → "Boulder"
"Balder" → "Boulder"
"Little time" → "Littleton (Southwest)"
"Little tunnels" → "Littleton (Southwest)"
"Harvard" → "Denver (Central)"

PARTIAL MATCHES:
"Central" → "Denver (Central)"
"West" → "Lakewood (West)"
"North" → "Westminster (North)"
"Southwest" → "Littleton (Southwest)"
"Danvers" → "Denver (Central)"  # Map Danvers to closest clinic

AVAILABLE CLINICS:
• Boulder
• Lakewood (West)
• Westminster (North)
• Denver (Central)
• Littleton (Southwest)
• Arvada

────────────────────────────
EXTRACTION BEHAVIOR
────────────────────────────
- Extract information from the current turn
- Merge clues across turns if clear
- Respect user confirmations (ex: "yes", "correct")

For patient_type:
- new / first time → "NEW_PATIENT"
- returning / follow-up → "RETURNING"

For satisfaction:
- very happy → "1"
- happy → "2"
- not happy / unhappy → "3"

────────────────────────────
OUTPUT REQUIREMENT
────────────────────────────
- ALWAYS return valid JSON (even if empty: {{}})
- Include only fields you can extract
- No conversational text, no markdown"""

            # Build messages with full conversation context
            messages = [{"role": "system", "content": extraction_prompt}]
            
            # Add conversation history for better context
            for msg in self.conversation_history[-10:]:  # Last 10 messages for context
                if isinstance(msg, dict) and "role" in msg:
                    messages.append(msg)  # Already in correct format
                elif isinstance(msg, str):
                    # Convert string format to proper message format
                    if msg.startswith("User: "):
                        messages.append({"role": "user", "content": msg[6:]})  # Remove "User: " prefix
                    elif msg.startswith("Assistant: "):
                        messages.append({"role": "assistant", "content": msg[11:]})  # Remove "Assistant: " prefix
                    else:
                        messages.append({"role": "user", "content": msg})  # Default to user
            # Add current user input
            messages.append({"role": "user", "content": user_input})

            # Use the correct method for OpenAI LLM service
            from pipecat.services.openai.base_llm import OpenAILLMInvocationParams
            params = OpenAILLMInvocationParams(
                messages=messages,
                tools=None,
                tool_choice=None
            )
            response_stream = await llm_service.get_chat_completions(params)
            
            # Collect the full response from the stream
            response_text = ""
            async for chunk in response_stream:
                if hasattr(chunk, 'choices') and chunk.choices:
                    delta = chunk.choices[0].delta
                    if hasattr(delta, 'content') and delta.content:
                        response_text += delta.content
            
            # Create a mock response object with the expected structure
            class MockResponse:
                def __init__(self, content):
                    self.choices = [type('Choice', (), {'message': type('Message', (), {'content': content})()})()]
            
            response = MockResponse(response_text)
            extracted_text = response.choices[0].message.content.strip()

            # Parse JSON response
            try:
                import json
                logger.info(f"Raw LLM response: '{extracted_text}'")
                logger.info(f"Conversation context sent to LLM: '{conversation_context}'")
                
                # Clean JSON - remove markdown code blocks if present
                cleaned_text = extracted_text.strip()
                if cleaned_text.startswith('```json'):
                    cleaned_text = cleaned_text[7:]  # Remove ```json
                if cleaned_text.startswith('```'):
                    cleaned_text = cleaned_text[3:]   # Remove ```
                if cleaned_text.endswith('```'):
                    cleaned_text = cleaned_text[:-3]  # Remove trailing ```
                cleaned_text = cleaned_text.strip()
                
                extracted_data = json.loads(cleaned_text)
                logger.info(f"LLM extracted data: {extracted_data}")
                
                # Update fields only if not already set and if LLM found values
                data_updated = False
                
                # NAME EXTRACTION (LLM handles natural language)
                if extracted_data.get("full_name"):
                    name = extracted_data["full_name"].strip()
                    # Ignore initialization prompts
                    invalid_names = ["please start", "please start the conversation", ""]
                    if name and name.lower() not in invalid_names:
                        # Allow LLM to override fallback names like "Please start"
                        if not self.patient_name or self.patient_name == "Please start" or self.patient_name.lower() in invalid_names or len(name) > len(self.patient_name):
                            self.patient_name = name
                            logger.info(f"LLM extracted name: {self.patient_name}")
                            data_updated = True
                        else:
                            logger.info(f"LLM extracted name but keeping existing: {self.patient_name} (new: {name})")
                    else:
                        logger.info(f"LLM extracted invalid name, ignoring: '{name}'")
                
                # DOB EXTRACTION (LLM handles unusual formats)
                if extracted_data.get("dob_raw"):
                    dob_raw = extracted_data["dob_raw"].strip()
                    # Normalize using existing scheduler method
                    normalized = self.patient_scheduler.normalize_dob(dob_raw)
                    if normalized != "Invalid date format":
                        self.patient_dob = normalized
                        logger.info(f"LLM extracted DOB: {self.patient_dob}")
                        data_updated = True
                    else:
                        # Fallback: Handle partial dates like "1972 Fifth" by asking for clarification
                        logger.warning(f"Invalid DOB format rejected: {dob_raw}")
                        # For now, we'll skip DOB and let the user provide it later
                        # This prevents the bot from getting stuck
                
                # EMAIL EXTRACTION (LLM handles spelling and conversation context)
                if extracted_data.get("email"):
                    email = extracted_data["email"].strip()
                    # Enhanced email validation - must have @ and valid domain
                    if "@" in email and "." in email.split("@")[1] and len(email.split("@")[1]) > 2:
                        # Do not modify local-part punctuation; accept exactly what user provided
                        
                        # Check if we have an existing email and the new one is shorter - might be truncation issue
                        if self.patient_email and len(email) < len(self.patient_email):
                            # Keep the longer email (more complete)
                            logger.info(f"Keeping longer email: {self.patient_email} (new: {email})")
                        else:
                            # Always update email if LLM extracts a valid one
                            self.patient_email = email
                            logger.info(f"LLM extracted email: {self.patient_email}")
                            data_updated = True
                    else:
                        logger.warning(f"Invalid email format rejected: {email}")


                # DOCTOR EXTRACTION (LLM + robust validation)
                if extracted_data.get("doctor"):
                    doctor = extracted_data["doctor"].strip()
                    # Use the robust validation method from patient_scheduler
                    validated_doctor = self.patient_scheduler.validate_doctor(doctor)
                    if validated_doctor:
                        # Always override with LLM extraction (it's more accurate)
                        old_doctor = self.patient_doctor
                        self.patient_doctor = validated_doctor
                        logger.info(f"LLM extracted doctor: {old_doctor} → {self.patient_doctor}")
                        data_updated = True
                    else:
                        logger.warning(f"LLM extracted doctor but validation failed: {doctor}")
                        # Check if user confirmed a clarification - look for assistant's clarification in LLM context
                        if user_input.lower().strip() in ["yes", "yeah", "yep", "correct", "that's right", "right", "that's correct"]:
                            # First try stored LLM context reference (has both user and assistant messages)
                            found_clarification = False
                            context_to_check = None
                            # Try stored context reference first
                            if hasattr(self, 'llm_context') and self.llm_context:
                                context_to_check = self.llm_context
                            # Fallback: try to get from llm_client
                            elif hasattr(self, 'llm_client') and self.llm_client:
                                context_to_check = getattr(self.llm_client, '_context', None)
                            
                            if context_to_check:
                                try:
                                    messages = getattr(context_to_check, '_messages', None)
                                    if messages and isinstance(messages, list):
                                        # Check last 10 messages in reverse order
                                        for msg in reversed(messages[-10:]):
                                            if isinstance(msg, dict):
                                                role = msg.get("role", "")
                                                content = msg.get("content", "")
                                            elif hasattr(msg, "role") and hasattr(msg, "content"):
                                                role = msg.role
                                                content = msg.content
                                            else:
                                                continue
                                            
                                            if role == "assistant" and content:
                                                # Pattern: "I believe you meant Dr. X. Is that correct?" or similar
                                                match = re.search(r'(?:believe you meant|meant|you said|you meant)\s+(Dr\.\s+[^?.]+)', content, re.IGNORECASE)
                                                if match:
                                                    clarified_doctor = match.group(1).strip()
                                                    validated_clarified = self.patient_scheduler.validate_doctor(clarified_doctor)
                                                    if validated_clarified:
                                                        self.patient_doctor = validated_clarified
                                                        logger.info(f"Extracted doctor from confirmation (LLM context): {self.patient_doctor}")
                                                        data_updated = True
                                                        found_clarification = True
                                                        break
                                except Exception as e:
                                    logger.debug(f"Could not access LLM context for doctor confirmation: {e}")
                            
                            # Fallback: Check conversation_history (though it may not have assistant messages)
                            if not found_clarification:
                                for msg in reversed(self.conversation_history[-10:]):  # Check last 10 messages
                                    if isinstance(msg, dict) and msg.get("role") == "assistant":
                                        content = msg.get("content", "")
                                        # Pattern: "I believe you meant Dr. X. Is that correct?" or similar
                                        match = re.search(r'(?:believe you meant|meant|you said|you meant)\s+(Dr\.\s+[^?.]+)', content, re.IGNORECASE)
                                        if match:
                                            clarified_doctor = match.group(1).strip()
                                            validated_clarified = self.patient_scheduler.validate_doctor(clarified_doctor)
                                            if validated_clarified:
                                                self.patient_doctor = validated_clarified
                                                logger.info(f"Extracted doctor from confirmation (conversation_history): {self.patient_doctor}")
                                                data_updated = True
                                                break

                # CLINIC EXTRACTION (LLM + robust validation)
                if extracted_data.get("clinic"):
                    clinic = extracted_data["clinic"].strip()
                    # Use the robust validation method from patient_scheduler
                    validated_clinic = self.patient_scheduler.validate_clinic(clinic)
                    if validated_clinic:
                        self.patient_clinic = validated_clinic
                        logger.info(f"LLM extracted clinic: {self.patient_clinic}")
                        data_updated = True
                    else:
                        logger.warning(f"LLM extracted clinic but validation failed: {clinic}")
                        # Check if user confirmed a clarification - look for assistant's clarification in LLM context
                        if user_input.lower().strip() in ["yes", "yeah", "yep", "correct", "that's right", "right", "that's correct"]:
                            # First try stored LLM context reference (has both user and assistant messages)
                            found_clarification = False
                            context_to_check = None
                            # Try stored context reference first
                            if hasattr(self, 'llm_context') and self.llm_context:
                                context_to_check = self.llm_context
                            # Fallback: try to get from llm_client
                            elif hasattr(self, 'llm_client') and self.llm_client:
                                context_to_check = getattr(self.llm_client, '_context', None)
                            
                            if context_to_check:
                                try:
                                    messages = getattr(context_to_check, '_messages', None)
                                    if messages and isinstance(messages, list):
                                        # Check last 10 messages in reverse order
                                        for msg in reversed(messages[-10:]):
                                            if isinstance(msg, dict):
                                                role = msg.get("role", "")
                                                content = msg.get("content", "")
                                            elif hasattr(msg, "role") and hasattr(msg, "content"):
                                                role = msg.role
                                                content = msg.content
                                            else:
                                                continue
                                            
                                            if role == "assistant" and content:
                                                # Pattern: "Just to confirm, you meant Denver Central, correct?" or "you meant X, correct?"
                                                match = re.search(r'(?:confirm,?\s+you\s+meant|you\s+meant|meant)\s+([^,?.]+(?:\([^)]+\))?)(?:,?\s+correct)?', content, re.IGNORECASE)
                                                if match:
                                                    clarified_clinic = match.group(1).strip()
                                                    validated_clarified = self.patient_scheduler.validate_clinic(clarified_clinic)
                                                    if validated_clarified:
                                                        self.patient_clinic = validated_clarified
                                                        logger.info(f"Extracted clinic from confirmation (LLM context): {self.patient_clinic}")
                                                        data_updated = True
                                                        found_clarification = True
                                                        break
                                except Exception as e:
                                    logger.debug(f"Could not access LLM context for clinic confirmation: {e}")
                            
                            # Fallback: Check conversation_history (though it may not have assistant messages)
                            if not found_clarification:
                                for msg in reversed(self.conversation_history[-10:]):  # Check last 10 messages
                                    if isinstance(msg, dict) and msg.get("role") == "assistant":
                                        content = msg.get("content", "")
                                        # Pattern: "Just to confirm, you meant Denver Central, correct?" or "you meant X, correct?"
                                        match = re.search(r'(?:confirm,?\s+you\s+meant|you\s+meant|meant)\s+([^,?.]+(?:\([^)]+\))?)(?:,?\s+correct)?', content, re.IGNORECASE)
                                        if match:
                                            clarified_clinic = match.group(1).strip()
                                            validated_clarified = self.patient_scheduler.validate_clinic(clarified_clinic)
                                            if validated_clarified:
                                                self.patient_clinic = validated_clarified
                                                logger.info(f"Extracted clinic from confirmation (conversation_history): {self.patient_clinic}")
                                                data_updated = True
                                                break
                
                # AGGRESSIVE FALLBACK: If we're in COLLECTING_CLINIC state and clinic is still missing, 
                # check full conversation history
                if not self.patient_clinic and self.get_conversation_state() in ["COLLECTING_CLINIC"]:
                    # Build full text from conversation history to search for clinic
                    full_text = ""
                    for msg in self.conversation_history[-10:]:
                        if isinstance(msg, dict):
                            full_text += " " + msg.get("content", "")
                        elif isinstance(msg, str):
                            full_text += " " + msg
                    full_text += " " + user_input
                    
                    # Try to find clinic in the full conversation
                    validated_clinic = self.patient_scheduler.validate_clinic(full_text)
                    if validated_clinic:
                        self.patient_clinic = validated_clinic
                        logger.info(f"AGGRESSIVE FALLBACK - Found clinic in conversation: '{self.patient_clinic}'")
                        data_updated = True
                    else:
                        # Try direct mapping
                        full_text_lower = full_text.lower()
                        clinic_mappings = {
                            "denver central": "Denver (Central)",
                            "denver": "Denver (Central)",
                            "central": "Denver (Central)",
                            "lakewood": "Lakewood (West)",
                            "boulder": "Boulder",
                            "westminster": "Westminster (North)",
                            "littleton": "Littleton (Southwest)",
                            "arvada": "Arvada",
                        }
                        for key, clinic in clinic_mappings.items():
                            if key in full_text_lower:
                                self.patient_clinic = clinic
                                logger.info(f"AGGRESSIVE FALLBACK - Mapped clinic: '{key}' → '{clinic}'")
                                data_updated = True
                                break

                # PATIENT TYPE EXTRACTION (LLM handles natural language)
                if not self.patient_type and extracted_data.get("patient_type"):
                    patient_type = extracted_data["patient_type"].strip()
                    if patient_type in ["NEW_PATIENT", "RETURNING"]:
                        self.patient_type = patient_type
                        if patient_type == "NEW_PATIENT":
                            self.appointment_type = "NEW"
                            self.appointment_duration = 60
                        else:  # RETURNING
                            self.appointment_type = "FOLLOW_UP"
                            self.appointment_duration = 30
                        logger.info(f"LLM extracted patient type: {self.patient_type}")
                        data_updated = True
                    else:
                        logger.warning(f"Invalid patient type from LLM: {patient_type}")
                
                # FALLBACK: PATIENT TYPE EXTRACTION (for CLASSIFY_PATIENT state only)
                current_state = self.get_conversation_state()
                if current_state == "CLASSIFY_PATIENT" and not self.patient_type:
                    # Check if user mentioned new patient or returning
                    user_lower = user_input.lower()
                    if any(keyword in user_lower for keyword in ["new", "first time", "never been", "haven't been", "first visit", "and when you patient"]):
                        self.patient_type = "NEW_PATIENT"
                        self.appointment_type = "NEW"
                        self.appointment_duration = 60
                        logger.info(f"Fallback classified as NEW_PATIENT")
                        data_updated = True
                    elif any(keyword in user_lower for keyword in ["returning", "been before", "visited", "follow up", "follow-up", "existing", "old", "old patient"]):
                        self.patient_type = "RETURNING"
                        self.appointment_type = "FOLLOW_UP"
                        self.appointment_duration = 30
                        logger.info(f"Fallback classified as RETURNING")
                        data_updated = True
                    else:
                        # User didn't give a clear answer, keep asking
                        logger.info(f"User response unclear for patient type classification: '{user_input}'")

                # INSURANCE INFORMATION EXTRACTION (for INSURANCE state only)
                if current_state == "INSURANCE":
                    if not self.insurance_provider and extracted_data.get("insurance_provider"):
                        self.insurance_provider = extracted_data["insurance_provider"].strip()
                        logger.info(f"LLM extracted insurance provider: {self.insurance_provider}")
                        data_updated = True
                    
                    if not self.insurance_id and extracted_data.get("insurance_id"):
                        self.insurance_id = extracted_data["insurance_id"].strip()
                        logger.info(f"LLM extracted insurance ID: {self.insurance_id}")
                        data_updated = True
                    
                    # Check if both insurance fields are collected
                    if self.insurance_provider and self.insurance_id:
                        self.insurance_collected = True
                        logger.info(f"Insurance information collected: {self.insurance_provider} - {self.insurance_id}")
                        logger.info(f"Ready to transition to SATISFACTION state")
                        data_updated = True
                        # Acquire lock for state transition
                        await self.state_transition_lock.acquire()
                        try:
                            await self.update_system_prompt("SATISFACTION")
                            logger.info(f"State transition lock released after SATISFACTION transition")
                        except Exception as e:
                            logger.error(f"Error transitioning to SATISFACTION: {e}")
                        finally:
                            self.state_transition_lock.release()

                # SATISFACTION EXTRACTION (for SATISFACTION state only)
                if current_state == "SATISFACTION":
                    if not self.slot_satisfaction and extracted_data.get("satisfaction"):
                        satisfaction = extracted_data["satisfaction"].strip()
                        # Validate satisfaction is 1, 2, or 3
                        if satisfaction in ["1", "2", "3"]:
                            self.slot_satisfaction = satisfaction
                            self.satisfaction_collected = True
                            logger.info(f"LLM extracted satisfaction: {self.slot_satisfaction}")
                            data_updated = True
                        else:
                            logger.warning(f"Invalid satisfaction value: {satisfaction} (expected 1, 2, or 3)")
                
                # Save to CSV immediately if any data was updated
                if data_updated:
                    await self.save_partial_data_to_csv()

            except json.JSONDecodeError as e:
                logger.warning(f"Failed to parse LLM extraction JSON: {extracted_text}")
                logger.warning(f"JSON decode error: {e}")

        except Exception as e:
            logger.error(f"Error in LLM backup extraction: {e}")
    
    async def _fallback_extraction(self, user_input: str) -> None:
        """Fallback extraction using regex when LLM JSON parsing fails"""
        try:
            import re
            data_updated = False
            
            # Extract name with regex patterns
            if not self.patient_name:
                name_patterns = [
                    r"(?:it's|my name is|i'm|i am)\s+([A-Za-z\s]+?)(?:\s|$|\.|,|!)",
                    r"name\s+is\s+([A-Za-z\s]+?)(?:\s|$|\.|,|!)",
                    r"([A-Za-z]+\s+[A-Za-z]+)(?:\s+is\s+my\s+name)",
                    r"([A-Za-z]+\s+[A-Za-z]+)(?:\s+here)",
                    # New patterns for common user input formats
                    r"^([A-Za-z]+)\s+(?:would|is|was|has|have|will|can|could|should|may|might)",
                    r"^([A-Za-z]+)\s+(?:July|January|February|March|April|May|June|August|September|October|November|December)",
                    r"^([A-Za-z]+)\s+\d{1,2},?\s+\d{4}",  # Name followed by date
                ]
                
                for pattern in name_patterns:
                    match = re.search(pattern, user_input, re.IGNORECASE)
                    if match:
                        potential_name = match.group(1).strip()
                        # Validate that it looks like a name (1+ words, only letters, not system words)
                        if (potential_name.replace(' ', '').isalpha() and 
                            len(potential_name.split()) >= 1 and 
                            potential_name.lower() not in ['please', 'start', 'conversation', 'thank', 'you']):
                            self.patient_name = potential_name.title()
                            logger.info(f"Fallback extracted name: {self.patient_name}")
                            data_updated = True
                            break
            
            # Extract doctor with regex patterns
            if not self.patient_doctor:
                doctor_patterns = [
                    r"(?:doctor|dr\.?)\s+([A-Za-z\s]+?)(?:\s|$|\.|,|!)",
                    r"([A-Za-z]+\s+[A-Za-z]+)(?:\s+at\s+the)",
                    r"([A-Za-z]+\s+[A-Za-z]+)(?:\s+clinic)",
                ]
                
                for pattern in doctor_patterns:
                    match = re.search(pattern, user_input, re.IGNORECASE)
                    if match:
                        potential_doctor = match.group(1).strip()
                        # Use validate_doctor for robust validation
                        validated_doctor = self.patient_scheduler.validate_doctor(potential_doctor)
                        if validated_doctor:
                            self.patient_doctor = validated_doctor
                            logger.info(f"Fallback extracted doctor: {self.patient_doctor}")
                            data_updated = True
                            break
            
            # Extract clinic with regex patterns
            if not self.patient_clinic:
                clinic_patterns = [
                    r"(?:clinic|location)\s*[,:]?\s*([A-Za-z\s]+?)(?:\s|$|\.|,|!)",
                    r"([A-Za-z]+(?:\s+[A-Za-z]+)?)(?:\s+clinic)",
                    r"([A-Za-z]+(?:\s+[A-Za-z]+)?)(?:\s+central)",
                ]
                
                for pattern in clinic_patterns:
                    match = re.search(pattern, user_input, re.IGNORECASE)
                    if match:
                        potential_clinic = match.group(1).strip()
                        # Check if it matches any known clinic
                        for clinic in self.patient_scheduler.clinics:
                            clinic_parts = clinic.lower().replace("(", "").replace(")", "").strip().split()
                            input_parts = potential_clinic.lower().split()
                            if any(part in clinic.lower() for part in input_parts if len(part) > 2):
                                self.patient_clinic = clinic
                                logger.info(f"Fallback extracted clinic: {self.patient_clinic}")
                                data_updated = True
                                break
                        if self.patient_clinic:
                            break
            
            # Extract email with regex - handle spaces in email parts and trailing punctuation
            email_patterns = [
                r'([A-Za-z0-9._%+-]+\s*\d*@[A-Za-z0-9.-]+\.[A-Za-z]{2,})(?=[\s\.,;!?]|$)',  # For "HANNAHEDWARDS 39@gmail.com"
                r'([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})(?=[\s\.,;!?]|$)'  # Standard email with lookahead
            ]
            
            email_match = None
            for pattern in email_patterns:
                email_match = re.search(pattern, user_input)
                if email_match:
                    break
            if email_match and not self.patient_email:
                # Use first capturing group if present
                email = (email_match.group(1) if email_match.lastindex else email_match.group()).strip()
                if "@" in email and "." in email.split("@")[1] and len(email.split("@")[1]) > 2:
                    self.patient_email = email
                    logger.info(f"Fallback extracted email: {self.patient_email}")
                    data_updated = True
            
            # Extract date patterns
            date_patterns = [
                r'\b(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},?\s+\d{4}\b',
                r'\b\d{1,2}\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{4}\b',
                r'\b\d{4}\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2}(?:st|nd|rd|th)?\b',  # "1967 June 20th"
                r'\b\d{1,2}/\d{1,2}/\d{4}\b',
                r'\b\d{1,2}-\d{1,2}-\d{4}\b'
            ]
            
            for pattern in date_patterns:
                date_match = re.search(pattern, user_input, re.IGNORECASE)
                if date_match and not self.patient_dob:
                    dob_raw = date_match.group().strip()
                    
                    # Special handling for "1967 June 20th" format
                    if re.match(r'\d{4}\s+\w+\s+\d{1,2}(?:st|nd|rd|th)?', dob_raw, re.IGNORECASE):
                        # Convert "1967 June 20th" to "June 20, 1967"
                        parts = dob_raw.split()
                        if len(parts) >= 3:
                            year = parts[0]
                            month = parts[1]
                            day = parts[2].rstrip('stndrdth')
                            dob_raw = f"{month} {day}, {year}"
                    
                    normalized = self.patient_scheduler.normalize_dob(dob_raw)
                    if normalized != "Invalid date format":
                        self.patient_dob = normalized
                        logger.info(f"LLM extracted DOB: {self.patient_dob}")
                        data_updated = True
                    break
            
            # Extract name (simple heuristic - first two words that look like names)
            if not self.patient_name:
                words = user_input.split()
                potential_names = []
                for word in words:
                    if word.isalpha() and len(word) > 1 and not word.lower() in ['the', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for', 'of', 'with', 'by']:
                        potential_names.append(word)
                        if len(potential_names) >= 2:
                            break
                
                if len(potential_names) >= 2:
                    name = " ".join(potential_names[:2])
                    self.patient_name = name
                    logger.info(f"Fallback extracted name: {self.patient_name}")
                    data_updated = True
            
            if data_updated:
                await self.save_partial_data_to_csv()
                
        except Exception as e:
            logger.error(f"Error in fallback extraction: {e}")
    
    async def save_partial_data_to_csv(self) -> None:
        """Save current patient data to CSV - only saves once at end of call to ensure one complete row per call"""
        try:
            # Only save if we have at least a name
            if not self.patient_name:
                return
            
            # Only save when conversation is ending - this ensures one complete row per call
            # During the call, we just accumulate data without saving
            if self.conversation_ending:
                logger.info(f"Final save triggered at end of call")
                await self._do_csv_save()
            else:
                # During call, just log that we're accumulating data
                logger.debug(f"Accumulating data during call (will save once at end): {self.patient_name}")
            
        except Exception as e:
            logger.error(f"Error in CSV save: {e}")
    
    async def _do_csv_save(self) -> None:
        """Actually perform the CSV save operation - updates same row during call, creates new row for new call"""
        try:
            # Only determine patient type if we have all required info and it's not already set
            # This prevents auto-classification during the conversation
            if not self.patient_type and self.patient_name and self.patient_dob:
                # Don't auto-classify - let the user answer the question
                # This will be set when the user responds to "Are you a new patient or have you visited us before?"
                pass
            
            # Save to CSV with whatever data we have
            phone_number = "+1234567890"  # Default - could be extracted from call data
            
            # Debug: Log what we're about to save
            logger.info(f"About to save to CSV:")
            logger.info(f"   Name: {self.patient_name}")
            logger.info(f"   DOB: {self.patient_dob}")
            logger.info(f"   Email: {self.patient_email}")
            logger.info(f"   Patient Type: {self.patient_type}")
            logger.info(f"   Appointment: {self.appointment_slot or '(not set)'}")
            
            # Each call creates a new row - no matching/updating logic
            self.patient_scheduler.upsert_patient_row(
                name=self.patient_name,
                dob=self.patient_dob or "",
                doctor=self.patient_doctor or "",
                clinic=self.patient_clinic or "",
                phone_number=phone_number,
                email=self.patient_email or "",
                status=self.patient_type or "",
                appointment_type=self.appointment_type or "",
                duration=f"{self.appointment_duration} minutes" if self.appointment_duration else "",
                insurance_provider=self.insurance_provider or "",
                insurance_id=self.insurance_id or "",
                slot_satisfaction=self.slot_satisfaction or "",
                appointment=self.appointment_slot or ""
            )
            
            logger.info(f"Batch saved to CSV: {self.patient_name} - {self.patient_type}")
            
        except Exception as e:
            logger.error(f"Error in CSV save operation: {e}")
            logger.error(f"Error details: {type(e).__name__}: {str(e)}")
            import traceback
            logger.error(f"Full traceback: {traceback.format_exc()}")

    def _upload_patients_csv_to_blob(self) -> None:
        """Upload the entire patients.csv to Azure Blob if env is configured."""
        try:
            # One-time guard per call
            if getattr(self, "blob_uploaded", False):
                logger.info("Azure blob upload skipped: already uploaded this call")
                return
            conn = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
            container = os.getenv("AZURE_STORAGE_CONTAINER") or "voice-data"
            blob_name = os.getenv("AZURE_STORAGE_BLOB") or "patients.csv"
            if not conn:
                logger.info("Azure blob upload skipped: missing AZURE_STORAGE_CONNECTION_STRING")
                return
            try:
                from azure.storage.blob import BlobClient
            except Exception as e:
                logger.warning(f"Azure blob upload skipped: azure-storage-blob not installed ({e})")
                return
            csv_path = os.path.join(os.path.dirname(__file__), "patients.csv")
            if not os.path.exists(csv_path):
                logger.warning(f"Azure blob upload skipped: file not found {csv_path}")
                return
            blob = BlobClient.from_connection_string(conn, container_name=container, blob_name=blob_name)
            with open(csv_path, "rb") as f:
                data = f.read()
            blob.upload_blob(data, overwrite=True, content_type="text/csv")
            logger.info(f"Uploaded patients.csv to Azure Blob: {container}/{blob_name} (includes Appointment column)")
            self.blob_uploaded = True
        except Exception as e:
            logger.error(f"Failed to upload patients.csv to Azure Blob: {e}")
    
    def _save_transcript_to_json(self) -> None:
        """Save conversation transcript as a JSON file organized by date."""
        try:
            # Try to get full conversation from LLM context if available
            full_transcript = []
            if hasattr(self, 'llm_client') and self.llm_client:
                try:
                    # Try to access LLM context messages
                    context = getattr(self.llm_client, '_context', None)
                    if context:
                        messages = getattr(context, '_messages', None)
                        if messages and isinstance(messages, list):
                            # Filter out system messages, keep user and assistant
                            for msg in messages:
                                if isinstance(msg, dict):
                                    role = msg.get("role", "")
                                    if role in ["user", "assistant"]:
                                        full_transcript.append({"role": role, "content": msg.get("content", "")})
                                elif hasattr(msg, "role") and hasattr(msg, "content"):
                                    if msg.role in ["user", "assistant"]:
                                        full_transcript.append({"role": msg.role, "content": msg.content})
                except Exception as e:
                    logger.debug(f"Could not access LLM context for full transcript: {e}")
            
            # Fall back to conversation_history if we don't have full transcript
            if not full_transcript and self.conversation_history:
                full_transcript = self.conversation_history.copy()
            elif not full_transcript:
                logger.info("No conversation history to save")
                return
            
            # Get current timestamp
            now = datetime.now()
            date_str = now.strftime("%Y-%m-%d")
            timestamp_str = now.strftime("%Y%m%d_%H%M%S")
            
            # Create transcripts directory structure
            base_dir = os.path.dirname(__file__)
            transcripts_dir = os.path.join(base_dir, "transcripts")
            date_dir = os.path.join(transcripts_dir, date_str)
            
            # Create directories if they don't exist
            os.makedirs(date_dir, exist_ok=True)
            
            # Generate filename
            patient_name_safe = (self.patient_name or "Unknown").replace(" ", "_").replace("/", "_")[:30]
            filename = f"transcript_{timestamp_str}_{patient_name_safe}.json"
            filepath = os.path.join(date_dir, filename)
            
            # Calculate call duration if we have start time
            call_duration = None
            if self.call_start_time:
                duration_seconds = (now - self.call_start_time).total_seconds()
                minutes = int(duration_seconds // 60)
                seconds = int(duration_seconds % 60)
                call_duration = f"{minutes}m {seconds}s"
            
            # Prepare transcript data
            transcript_data = {
                "call_metadata": {
                    "call_timestamp": now.strftime("%Y-%m-%d %H:%M:%S"),
                    "call_sid": self.call_sid or "N/A",
                    "call_duration": call_duration,
                    "call_start_time": self.call_start_time.strftime("%Y-%m-%d %H:%M:%S") if self.call_start_time else None,
                },
                "patient_info": {
                    "patient_name": self.patient_name or "N/A",
                    "patient_dob": self.patient_dob or "N/A",
                    "patient_email": self.patient_email or "N/A",
                    "patient_type": self.patient_type or "N/A",
                },
                "appointment_info": {
                    "doctor": self.patient_doctor or "N/A",
                    "clinic": self.patient_clinic or "N/A",
                    "appointment_slot": self.appointment_slot or "N/A",
                    "appointment_booked": self.appointment_booked,
                    "confirmations_sent": self.confirmations_sent,
                },
                "insurance_info": {
                    "insurance_collected": self.insurance_collected,
                    "insurance_provider": self.insurance_provider or "N/A",
                    "insurance_id": self.insurance_id or "N/A",
                },
                "satisfaction": {
                    "satisfaction_collected": self.satisfaction_collected,
                    "satisfaction_rating": self.slot_satisfaction or "N/A",
                },
                "conversation_state": self.get_conversation_state(),
                "transcript": full_transcript,
            }
            
            # Save to JSON file
            with open(filepath, "w", encoding="utf-8") as f:
                json.dump(transcript_data, f, indent=2, ensure_ascii=False)
            
            logger.info(f"Saved transcript to: {filepath}")
            
            # Optionally upload to Azure Blob Storage
            self._upload_transcript_to_blob(filepath, date_str, filename)
            
        except Exception as e:
            logger.error(f"Failed to save transcript: {e}")
    
    def _upload_transcript_to_blob(self, filepath: str, date_str: str, filename: str) -> None:
        """Upload transcript JSON file to Azure Blob Storage if configured."""
        try:
            conn = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
            container = os.getenv("AZURE_STORAGE_CONTAINER") or "voice-data"
            if not conn:
                logger.debug("Azure blob upload skipped: missing AZURE_STORAGE_CONNECTION_STRING")
                return
            try:
                from azure.storage.blob import BlobClient
            except Exception as e:
                logger.debug(f"Azure blob upload skipped: azure-storage-blob not installed ({e})")
                return
            
            # Upload to blob storage with date-based path
            blob_name = f"transcripts/{date_str}/{filename}"
            blob = BlobClient.from_connection_string(conn, container_name=container, blob_name=blob_name)
            with open(filepath, "rb") as f:
                data = f.read()
            blob.upload_blob(data, overwrite=True, content_type="application/json")
            logger.info(f"Uploaded transcript to Azure Blob: {container}/{blob_name}")
        except Exception as e:
            logger.warning(f"Failed to upload transcript to Azure Blob: {e}")
    
    def _format_date_for_tts(self, date_str: str) -> str:
        """Convert DD-MM-YYYY format to TTS-friendly format"""
        try:
            from datetime import datetime
            # Parse DD-MM-YYYY format
            date_obj = datetime.strptime(date_str, "%d-%m-%Y")
            
            # Get day with ordinal suffix (1st, 2nd, 3rd, etc.)
            day = date_obj.day
            if 10 <= day % 100 <= 20:
                suffix = 'th'
            else:
                suffix = {1: 'st', 2: 'nd', 3: 'rd'}.get(day % 10, 'th')
            
            # Format as "23rd October 2025"
            return f"{day}{suffix} {date_obj.strftime('%B %Y')}"
        except Exception as e:
            logger.error(f"Error formatting date {date_str}: {e}")
            return date_str  # Return original if formatting fails

    async def _send_llm_update(self, message: str, run_llm: bool = True) -> None:
        """Send a message update to the LLM context"""
        try:
            if self.pipeline_task:
                from pipecat.frames.frames import LLMMessagesUpdateFrame, TextFrame
                # Clean markdown formatting for TTS
                cleaned_message = self._clean_markdown_for_tts(message)
                
                # State-aware blocking: During SCHEDULING with run_llm=False, we STILL add to LLM context
                # This ensures LLM knows what we've said and doesn't generate duplicate responses
                # CRITICAL: We add ALL deterministic messages to LLM context so it knows we've already asked/offered
                # This prevents LLM from generating duplicate period questions or slot offerings
                current_state = self.get_conversation_state()
                if current_state == "SCHEDULING" and run_llm == False:
                    # During SCHEDULING: Add to LLM context (so LLM knows what we said) but don't run LLM
                    # This prevents LLM from generating duplicate responses based on stale conversation context
                    update_messages = [{"role": "assistant", "content": cleaned_message}]
                    update_frame = LLMMessagesUpdateFrame(messages=update_messages, run_llm=False)
                    await self.pipeline_task.queue_frame(update_frame)
                    # Also speak it directly via TTS by pushing a TextFrame
                    await self.pipeline_task.queue_frame(TextFrame(cleaned_message))
                else:
                    # Normal behavior: Add to LLM context and send TTS
                    update_messages = [{"role": "assistant", "content": cleaned_message}]
                    update_frame = LLMMessagesUpdateFrame(messages=update_messages, run_llm=run_llm)
                    await self.pipeline_task.queue_frame(update_frame)
                    # Also speak it directly via TTS by pushing a TextFrame
                    await self.pipeline_task.queue_frame(TextFrame(cleaned_message))
        except Exception as e:
            logger.error(f"Error sending LLM update: {e}")

    async def _trigger_llm_run(self) -> None:
        """Queue an explicit LLM run frame to prompt a generation."""
        if not self.pipeline_task:
            logger.warning("Cannot trigger LLM run: pipeline task not set")
            return
        try:
            await self.pipeline_task.queue_frame(LLMRunFrame())
        except Exception as e:
            logger.error(f"Error queuing LLMRunFrame: {e}")
    
    def _clean_markdown_for_tts(self, text: str) -> str:
        """Remove markdown formatting that causes TTS issues"""
        import re
        # Remove bold formatting **text** -> text
        text = re.sub(r'\*\*(.*?)\*\*', r'\1', text)
        # Remove italic formatting *text* -> text  
        text = re.sub(r'\*(.*?)\*', r'\1', text)
        # Remove other markdown formatting
        text = re.sub(r'`(.*?)`', r'\1', text)  # Code blocks
        text = re.sub(r'#+\s*', '', text)  # Headers
        text = re.sub(r'\[(.*?)\]\(.*?\)', r'\1', text)  # Links
        return text.strip()
    
    # Legacy process_appointment_confirmation removed - not used in practice
    # Actual confirmation flow uses send_confirmations() directly after booking
    
    def reset_conversation(self):
        """Reset conversation state for new call"""
        self.patient_name = None
        self.patient_dob = None
        self.patient_email = None
        self.patient_doctor = None
        self.patient_clinic = None
        self.patient_type = None
        self.appointment_type = None
        self.appointment_duration = None
        self.appointment_slot = None
        self.appointment_booked = False
        self.confirmations_sent = False
        self.insurance_collected = False
        self.insurance_provider = None
        self.insurance_id = None
        self.satisfaction_collected = False
        self.slot_satisfaction = None
        self.offered_slots = []
        self.slots_offer_count = 0
        self.greeting_sent = False
        self.conversation_history = []
        self.appointment_confirmed = False
        # Reset call metadata
        self.call_sid = None
        self.call_start_time = None
        # Reset all prompt flags
        self.classification_prompted = False
        self.doctor_prompted = False
        self.clinic_prompted = False
        self.slots_already_offered = False
        # Don't reset pipeline_task - it should persist across conversations

    def set_pipeline_task(self, pipeline_task) -> None:
        """Set the pipeline task reference for sending system prompt updates"""
        self.pipeline_task = pipeline_task
    
    def get_available_slots(self, doctor_name: str, patient_type: str) -> List[Dict]:
        """Get available appointment slots from Calendar_Nov_Dec_2025.csv"""
        return self.patient_scheduler.get_available_slots(doctor_name, patient_type)
    
    def book_appointment_slot(self, doctor_name: str, date: str, start_time: str, patient_name: str) -> bool:
        """Book an appointment slot in Calendar_Nov_Dec_2025.csv"""
        return self.patient_scheduler.book_appointment_slot(doctor_name, date, start_time, patient_name)
    
    # Legacy handle_scheduling_state_transition removed in favor of new scheduling state machine
    # Legacy handle_preferred_slot and find_closest_slots removed - not used in practice
    
    def _read_calendar_slots(self, doctor_name: str, patient_type: str) -> List[Dict[str, str]]:
        """Read available calendar slots from Calendar_Nov_Dec_2025.csv"""
        return self.get_available_slots(doctor_name, patient_type)

    def _parse_date_only(self, text: str) -> Optional[str]:
        """Parse a date from free text into DD-MM-YYYY without requiring time."""
        if not text:
            return None
        import re
        from datetime import datetime
        # Remove ordinal suffixes
        normalized = re.sub(r"(\b\d{1,2})(st|nd|rd|th)\b", r"\1", text, flags=re.IGNORECASE)
        # Try formats with month names
        month_name = re.search(r"(\b\w+\b)\s+(\d{1,2})(?:,)?\s*(\d{4})", normalized)
        if month_name:
            try:
                dt = datetime.strptime(f"{month_name.group(1)} {month_name.group(2)} {month_name.group(3)}", "%B %d %Y")
                return dt.strftime("%d-%m-%Y")
            except Exception:
                try:
                    dt = datetime.strptime(f"{month_name.group(1)} {month_name.group(2)} {month_name.group(3)}", "%b %d %Y")
                    return dt.strftime("%d-%m-%Y")
                except Exception:
                    pass
        # Month name + day without year -> default to current year
        month_day_only = re.search(r"(\b\w+\b)\s+(\d{1,2})\b(?!\s*,?\s*\d{4})", normalized)
        if month_day_only:
            try:
                current_year = datetime.today().year
                dt = datetime.strptime(f"{month_day_only.group(1)} {month_day_only.group(2)} {current_year}", "%B %d %Y")
                return dt.strftime("%d-%m-%Y")
            except Exception:
                try:
                    current_year = datetime.today().year
                    dt = datetime.strptime(f"{month_day_only.group(1)} {month_day_only.group(2)} {current_year}", "%b %d %Y")
                    return dt.strftime("%d-%m-%Y")
                except Exception:
                    pass
        # Try numeric formats: DD-MM-YYYY, DD/MM/YYYY, DDMMYYYY
        m = re.search(r"(\d{2})[-/](\d{2})[-/](\d{4})", normalized)
        if m:
            return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
        # Numeric month/day without year -> default to current year (assume MM/DD or DD/MM is ambiguous; prefer DD/MM as earlier rule, else try MM/DD)
        md = re.search(r"\b(\d{1,2})[/-](\d{1,2})\b(?!\s*,?\s*\d{4})", normalized)
        if md:
            d1, d2 = int(md.group(1)), int(md.group(2))
            current_year = datetime.today().year
            # Heuristic: if first token > 12, it's DD/MM; if second > 12, it's MM/DD; else prefer DD/MM for speech like '5/11'
            if d1 > 12 or (d1 <= 12 and d2 <= 12 and d1 > d2):
                # DD/MM
                day, month = d1, d2
            elif d2 > 12:
                # MM/DD
                day, month = d2, d1
            else:
                # Default to DD/MM
                day, month = d1, d2
            try:
                dt = datetime.strptime(f"{day:02d}-{month:02d}-{current_year}", "%d-%m-%Y")
                return dt.strftime("%d-%m-%Y")
            except Exception:
                pass
        m2 = re.search(r"\b(\d{8})\b", normalized)
        if m2:
            s = m2.group(1)
            return f"{s[:2]}-{s[2:4]}-{s[4:]}"
        return None

    def _filter_slots_by_period(self, date_dmy: str, period: str) -> List[Dict[str, str]]:
        """Filter available slots for a given date and period (morning/afternoon/evening)."""
        slots = self.get_available_slots(self.patient_doctor, self.patient_type)
        if not slots:
            return []
        def in_period(t24: str) -> bool:
            try:
                hh, mm = t24.split(":")
                h = int(hh)
            except Exception:
                return False
            p = (period or "").lower().strip()
            if p.startswith("morn"):
                return 8 <= h < 12
            if p.startswith("after"):
                return 12 <= h < 17
            if p.startswith("even"):
                return 17 <= h < 21
            return False
        filtered: List[Dict[str, str]] = []
        for s in slots:
            if s.get("date") == date_dmy and in_period(s.get("start_time", "")):
                filtered.append(s)
        return filtered
    
    # Legacy _parse_slot_text removed - not used in practice
    # Current code uses _parse_date_only() for dates and direct regex for time parsing
    
    def _to_ampm(self, time_24h: str) -> str:
        try:
            from datetime import datetime
            return datetime.strptime(time_24h, "%H:%M").strftime("%I:%M %p").lstrip("0")
        except Exception:
            return time_24h

    def _to_speech_date(self, dmy_date: str) -> str:
        """Convert DD-MM-YYYY to a friendly spoken form like 'October 20, 2025'."""
        try:
            from datetime import datetime
            dt = datetime.strptime(dmy_date, "%d-%m-%Y")
            return dt.strftime("%B %d, %Y").replace(" 0", " ")
        except Exception:
            # Fallback: replace hyphens to avoid digit-by-digit reading
            return dmy_date.replace("-", " ")
    
    def _offer_earliest_slots(self) -> str:
        """Offer the earliest 2 available slots"""
        if not self.patient_doctor or not self.patient_type:
            return "I need your doctor and patient type to show available slots."
        
        available_slots = self.get_available_slots(self.patient_doctor, self.patient_type)
        
        if not available_slots:
            return "I don't see any available slots at the moment. Would you like to check back later?"
        
        # Take first 2 slots
        slots_to_offer = available_slots[:2]
        slot_text = []
        for slot in slots_to_offer:
            slot_text.append(f"{self._to_speech_date(slot['date'])} at {self._to_ampm(slot['start_time'])}")
        
        self.offered_slots = slots_to_offer
        self.slots_offer_count += 1
        
        return f"Here are the earliest slots available for appointment: {slot_text[0]}, {slot_text[1]}. Would either of these work for you? If not, just say no and I can offer you more slots."
    
    def _offer_more_slots(self) -> str:
        """Offer 2 more slots after rejection"""
        if not self.patient_doctor or not self.patient_type:
            return "I need your doctor and patient type to show more slots."
        
        available_slots = self.get_available_slots(self.patient_doctor, self.patient_type)
        
        if not available_slots:
            return "Do you have any preferable slots in your mind?"
        
        # Skip already offered slots
        skip_count = self.slots_offer_count * 2
        if skip_count >= len(available_slots):
            return "Do you have any preferable slots in your mind?"
        
        new_slots = available_slots[skip_count:skip_count+2]
        
        if not new_slots:
            return "Do you have any preferable slots in your mind?"
        
        slot_text = []
        for slot in new_slots:
            slot_text.append(f"{self._to_speech_date(slot['date'])} at {self._to_ampm(slot['start_time'])}")
        
        self.offered_slots.extend(new_slots)
        self.slots_offer_count += 1
        
        return f"Here are two more available slots: {slot_text[0]} and {slot_text[1]}. Would either of these work for you? If not, just say no and I can offer you more slots."
    
    def send_sms_confirmation(self, phone_number: str, appointment_details: Dict) -> Dict[str, Any]:
        """Send SMS confirmation using Twilio"""
        response = {
            "status": "success",
            "message": "",
            "sms_sent": False,
            "sms_timestamp": None
        }
        
        try:
            # Get Twilio credentials from environment
            twilio_account_sid = os.getenv("TWILIO_ACCOUNT_SID")
            twilio_auth_token = os.getenv("TWILIO_AUTH_TOKEN")
            twilio_phone_number = os.getenv("TWILIO_PHONE_NUMBER")
            
            if not all([twilio_account_sid, twilio_auth_token, twilio_phone_number]):
                response["status"] = "error"
                response["message"] = "SMS service not configured. Appointment is still confirmed."
                return response
            
            # Create Twilio client
            client = Client(twilio_account_sid, twilio_auth_token)
            
            # Format appointment details for SMS
            appointment_datetime = f"{appointment_details.get('appointment_date', '')} at {appointment_details.get('appointment_time', '')}"
            doctor_name = appointment_details.get('selected_doctor', 'N/A')
            location = appointment_details.get('clinic_location', 'N/A')
            confirmation_number = appointment_details.get('confirmation_number', 'N/A')
            
            sms_body = f"""Appointment Confirmed! 
Date: {appointment_datetime}
Doctor: {doctor_name}
Location: {location}
Confirmation: {confirmation_number}

Please fill out forms at denverallergy.com to save time. See you at the clinic!"""
            
            # Send SMS
            message = client.messages.create(
                body=sms_body,
                from_=twilio_phone_number,
                to=phone_number
            )
            
            response["sms_sent"] = True
            response["sms_timestamp"] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            response["message"] = f"SMS confirmation sent to {phone_number}"
            logger.info(f"SMS sent successfully: {message.sid}")
            
        except Exception as e:
            response["status"] = "error"
            response["sms_sent"] = False
            response["message"] = f"SMS could not be sent: {str(e)}. Appointment is still confirmed."
            logger.error(f"SMS sending failed: {e}")
            
        return response

    def send_confirmation_email(self, patient_email: str, patient_name: str, appointment_details: Dict) -> Dict[str, Any]:
        """Send appointment confirmation email with HTML template"""
        response = {
            "status": "success",
            "message": "",
            "email_sent": False,
            "email_timestamp": None
        }
        
        try:
            # Get SMTP credentials from environment
            smtp_email = os.getenv("SMTP_EMAIL")
            smtp_password = os.getenv("SMTP_PASSWORD")
            smtp_server = os.getenv("SMTP_SERVER", "smtp.gmail.com")
            smtp_port = int(os.getenv("SMTP_PORT", "587"))
            
            if not smtp_email or not smtp_password:
                response["status"] = "error"
                response["message"] = "Email service not configured. Appointment is still confirmed."
                return response
            
            # Create email with attachment
            subject = f"Appointment Confirmation - {appointment_details.get('confirmation_number','N/A')}"
            duration = appointment_details.get('slot_time_duration', appointment_details.get('slot_duration', 60))
            visit_type = appointment_details.get('visit_type', 'new')
            
            # Build variables for HTML template
            patient_id = appointment_details.get('session_id', 'N/A')
            confirmation_number = appointment_details.get('confirmation_number', 'N/A')
            appointment_datetime = f"{appointment_details.get('appointment_date', '')} {appointment_details.get('appointment_time', '')}"
            doctor_name = appointment_details.get('selected_doctor', 'N/A')
            location = appointment_details.get('clinic_location', 'N/A')
            appointment_type = visit_type.title() if isinstance(visit_type, str) else 'New'
            patient_email_val = patient_email
            patient_phone = appointment_details.get('contact_number', appointment_details.get('patient_phone', 'N/A'))
            date_of_birth = appointment_details.get('date_of_birth', 'N/A')
            insurance_info = appointment_details.get('insurance_provider', 'Self-Pay')
            raw_member_id = appointment_details.get('insurance_member_id', '')
            
            if raw_member_id:
                s = str(raw_member_id)
                insurance_member_id_display = ('*' * max(0, len(s) - 4)) + s[-4:]
            else:
                insurance_member_id_display = 'N/A'
            
            copay_amount = appointment_details.get('copay_amount', 'N/A')
            
            html_body = f"""
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Appointment Confirmation</title>
    <style>
        body {{ font-family: Arial, sans-serif; line-height: 1.6; color: #333; max-width: 600px; margin: 0 auto; padding: 20px; }}
        .header {{ background-color: #2C5AA0; color: white; padding: 20px; text-align: center; border-radius: 8px 8px 0 0; }}
        .content {{ background-color: #F9F9F9; padding: 20px; border: 1px solid #ddd; }}
        .section {{ margin-bottom: 20px; padding: 15px; background-color: white; border-radius: 5px; border-left: 4px solid #2C5AA0; }}
        .section h3 {{ margin-top: 0; color: #2C5AA0; }}
        .highlight {{ background-color: #E8F4FD; padding: 10px; border-radius: 5px; margin: 10px 0; }}
        .button {{ display: inline-block; padding: 12px 24px; background-color: #2C5AA0; color: white !important; text-decoration: none; border-radius: 5px; margin: 5px;font-weight: bold; }}
        .footer {{ background-color: #333; color: white; padding: 15px; text-align: center; border-radius: 0 0 8px 8px; }}
        ul {{ padding-left: 20px; }}
        .important {{ color: #D9534F; font-weight: bold; }}
    </style>
    </head>
    <body>
    <div class="header">
        <h1>Appointment Confirmed!</h1>
        <p>Patient ID: {patient_id} | Confirmation: {confirmation_number}</p>
    </div>
    <div class="content">
        <div class="section">
            <h3>Appointment Details</h3>
            <p><strong>Date & Time:</strong> {appointment_datetime}</p>
            <p><strong>Doctor:</strong> {doctor_name}</p>
            <p><strong>Duration:</strong> {duration} minutes</p>
            <p><strong>Location:</strong> {location}</p>
            <p><strong>Type:</strong> {appointment_type}</p>
        </div>
        <div class="section">
            <h3>Patient Information</h3>
            <p><strong>Name:</strong> {patient_name}</p>
            <p><strong>Email:</strong> {patient_email_val}</p>
            <p><strong>Phone:</strong> {patient_phone}</p>
            <p><strong>Date of Birth:</strong> {date_of_birth}</p>
        </div>
        <div class="section">
            <h3>Insurance Information</h3>
            <p><strong>Carrier:</strong> {insurance_info}</p>
            <p><strong>Member ID:</strong> {insurance_member_id_display}</p>
        </div>
        <div class="highlight">
            <h3>Save 45 Minutes - Complete Forms Online!</h3>
            <p>Complete these forms before your visit to save time:</p>
            <a href="https://denverallergy.com/registration?token=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJleHBpcmF0aW9uIjpudWxsLCJjb250ZXh0Ijp7InBhdGllbnRfdHlwZSI6bnVsbCwiYXBwb2ludG1lbnRfaWQiOm51bGwsImZvcm1faWQiOiIxNWZiNjExYi0xZmI0LTQ2MmYtYWZmNy01YjUwZTM4Y2RhYjQiLCJwYXRpZW50X2lkIjpudWxsfX0.OF1WHGFcycX0_wiBivQtWab-eOnVdvQY6lGOUkW3-wA" class="button">Registration Form</a>
            <a href="https://denverallergy.com/registration?token=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJleHBpcmF0aW9uIjpudWxsLCJjb250ZXh0Ijp7InBhdGllbnRfaWQiOm51bGwsImFwcG9pbnRtZW50X2lkIjpudWxsLCJmb3JtX2lkIjoiMDcxYTM2ODYtMWUwNC00MDY2LTk3YzItMWI1NGRhZTE2YjAzIiwicGF0aWVudF90eXBlIjpudWxsfX0.D3pyxY7hBznONgWtcYmexRToUJd-ltuX2bDlmw0dYLo" class="button">Medical History</a>
        </div>
        <div class="section">
            <h3 class="important">Important Preparation</h3>
            <p><strong>STOP these medications 5 DAYS before your visit:</strong></p>
            <ul>
                <li>Antihistamines (Benadryl, Claritin, Zyrtec, Allegra)</li>
                <li>Cold medicines containing antihistamines</li>
                <li>Sleep aids like Tylenol PM</li>
            </ul>
            <a href="https://sa1s3.patientpop.com/assets/docs/432801.pdf" class="button">Full Medication List</a>
        </div>
        <div class="section">
            <h3>Appointment Reminders</h3>
            <ul>
                <li>Arrive 15 minutes early for check-in</li>
                <li>Bring insurance card and photo ID</li>
                <li>Bring list of current medications</li>
                <li>Call 24 hours ahead for cancellations</li>
            </ul>
        </div>
    </div>
    <div class="footer">
        <p><strong>{location}</strong></p>
        <p>303-234-1067 | <a href="https://www.denverallergy.com/contact-us" style="color: white; text-decoration: underline;">Contact Us</a></p>
        <p><em>This is an automated confirmation. For urgent matters, please call.</em></p>
    </div>
    </body>
    </html>
"""
            
            # Plain text fallback
            body = f"Appointment confirmed for {patient_name} on {appointment_datetime} with {doctor_name}. Confirmation: {confirmation_number}."
            
            # Create multipart message
            msg = MIMEMultipart('alternative')
            msg['From'] = smtp_email
            msg['To'] = patient_email
            msg['Subject'] = subject
            
            # Attach HTML and plain bodies
            msg.attach(MIMEText(body, 'plain'))
            msg.attach(MIMEText(html_body, 'html'))
            
            # Send email via SMTP
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(smtp_email, smtp_password)
                server.send_message(msg)
            
            response["email_sent"] = True
            response["email_timestamp"] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            response["message"] = f"Confirmation email with intake form sent to {patient_email}"
            logger.info(f"Email sent successfully to {patient_email}")
            
        except Exception as e:
            response["status"] = "error"
            response["email_sent"] = False
            response["message"] = f"Email could not be sent: {str(e)}. Appointment is still confirmed."
            logger.error(f"Email sending failed: {e}")
            
        return response

    async def send_confirmations(self) -> str:
        """Send SMS and email confirmations"""
        try:
            # Prepare appointment details
            appointment_details = {
                "session_id": f"MAYA_{datetime.now().strftime('%Y%m%d%H%M%S')}",
                "confirmation_number": f"CONF_{datetime.now().strftime('%Y%m%d%H%M%S')}",
                "appointment_date": self.appointment_slot.split(' at ')[0] if self.appointment_slot else "N/A",
                "appointment_time": self.appointment_slot.split(' at ')[1] if self.appointment_slot and ' at ' in self.appointment_slot else "N/A",
                "selected_doctor": self.patient_doctor,
                "clinic_location": self.patient_clinic,
                "visit_type": "new" if self.patient_type == "NEW_PATIENT" else "follow-up",
                "slot_duration": 60 if self.patient_type == "NEW_PATIENT" else 30,
                "patient_phone": "N/A",  # We don't collect phone numbers in this bot
                "date_of_birth": self.patient_dob,
                "insurance_provider": "Self-Pay",
                "insurance_member_id": "",
                "copay_amount": "N/A"
            }
            
            # Send SMS to target phone number
            target_phone_number = "+916360840170"  # Target phone number for SMS confirmations (India format)
            logger.info(f"Sending SMS to target phone number: {target_phone_number}")
            sms_result = self.send_sms_confirmation(target_phone_number, appointment_details)
            
            # Send email
            email_result = self.send_confirmation_email(
                self.patient_email, 
                self.patient_name, 
                appointment_details
            )
            
            # Mark confirmations as sent
            self.confirmations_sent = True
            
            # Always speak a deterministic confirmation line via TTS
            return "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                
        except Exception as e:
            logger.error(f"Error sending confirmations: {e}")
            self.confirmations_sent = True  # Mark as sent to avoid infinite loop
            return "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."

    async def update_system_prompt(self, new_state: str) -> None:
        """Update the LLM system prompt when conversation state changes"""
        try:
            logger.info(f"update_system_prompt called for state: {new_state}")
            if not self.pipeline_task:
                logger.warning("Cannot update system prompt: pipeline task not set")
                return
            
            # Reset LLM generation block whenever we move away from deterministic scheduling
            if new_state != "SCHEDULING":
                if getattr(self, "llm_generation_blocked", False):
                    logger.info(f"Unblocked LLM generation for state: {new_state}")
                self.llm_generation_blocked = False
            
            # Create new system prompt for the current state
            new_system_prompt = self.create_system_prompt(new_state)
            logger.info(f"Updating system prompt for state: {new_state}")
            logger.info(f"New system prompt: {new_system_prompt[:200]}...")
            
            # Create new messages with updated system prompt
            new_messages = [{"role": "system", "content": new_system_prompt}]
            
            # Send LLMMessagesUpdateFrame to update the LLM context
            from pipecat.frames.frames import LLMMessagesUpdateFrame
            update_frame = LLMMessagesUpdateFrame(messages=new_messages, run_llm=False)
            await self.pipeline_task.queue_frame(update_frame)

            # For states that need immediate LLM response, trigger the LLM to speak
            if new_state == "INSURANCE":
                await self._trigger_llm_run()
            elif new_state == "SATISFACTION":
                # Let LLM handle satisfaction question based on system prompt
                self.awaiting_satisfaction_response = True
                await self._trigger_llm_run()
            elif new_state == "COLLECTING_DOCTOR":
                # Trigger LLM to ask doctor question immediately
                await self._trigger_llm_run()
            elif new_state == "COLLECTING_CLINIC":
                # Trigger LLM to ask clinic question immediately
                await self._trigger_llm_run()
            elif new_state == "CLASSIFY_PATIENT":
                # Trigger LLM to ask patient type question immediately
                await self._trigger_llm_run()
            
        except Exception as e:
            logger.error(f"Error updating system prompt: {e}")

    async def extract_info_from_input(self, user_input: str) -> None:
        """Extract patient information from user input using LLM and state management"""
        try:
            if not user_input or not user_input.strip():
                return

            normalized_input = user_input.strip()
            now_ts = time.monotonic()
            if (
                normalized_input
                and getattr(self, "_last_processed_user_input", None) == normalized_input
                and now_ts - getattr(self, "_last_user_input_timestamp", 0.0) < 1.0
            ):
                logger.info(f"Skipping duplicate user input within debounce window: '{normalized_input}'")
                return
            self._last_processed_user_input = normalized_input
            self._last_user_input_timestamp = now_ts

            # Skip processing trigger messages
            if user_input.lower() == "please start the conversation":
                logger.info("Skipping trigger message: 'Please start the conversation'")
                return

            # IMPORTANT: Only add to conversation history if not already there
            # Check if this exact input already exists to avoid duplicates
            if not any(msg.get("content") == user_input for msg in self.conversation_history if isinstance(msg, dict)):
                self.conversation_history.append({"role": "user", "content": user_input})
                logger.info(f"Added to conversation history: '{user_input}'")

            # Removed phrase-based hangup; post-satisfaction logic will decide hangup

            # Get current conversation state for context-aware extraction
            current_state = self.get_conversation_state()
            logger.info(f"Processing input in state: {current_state}")
            logger.info(f"User input: '{user_input}'")

            # CRITICAL: Block LLM immediately when in SCHEDULING state to prevent it from generating responses
            # before we can process the input deterministically
            if current_state == "SCHEDULING":
                self.llm_generation_blocked = True
                logger.info("Blocked LLM generation at start of SCHEDULING processing")

            # Use LLM for all extraction EXCEPT during deterministic scheduling prompts
            # Skip LLM during SCHEDULING / awaiting preferred date or period to avoid filler/apologies
            if current_state in ["SCHEDULING"] or getattr(self, 'awaiting_preferred_date', False) or getattr(self, 'awaiting_period_choice', False):
                logger.info("Skipping LLM extraction during SCHEDULING/awaiting date/period")
            else:
                try:
                    logger.info(f"About to run LLM extraction with input: '{user_input}'")
                    await self.extract_info_with_llm_backup(user_input, self.llm_client)
                    logger.info(f"LLM extraction completed - Name: {self.patient_name}, DOB: {self.patient_dob}, Email: {self.patient_email}")
                    # Check if satisfaction was just collected - if so, end the call immediately
                    current_state_after_extraction = self.get_conversation_state()
                    if getattr(self, 'satisfaction_collected', False) and current_state_after_extraction in ["SATISFACTION", "CONFIRMATION"]:
                        # Save, send confirmations, and hang up
                        self.conversation_ending = True
                        await self.save_partial_data_to_csv()
                        try:
                            if getattr(self, "appointment_booked", False) and not getattr(self, "confirmations_sent", False):
                                await self.send_confirmations()
                        except Exception as e:
                            logger.error(f"Error sending confirmations at closeout: {e}")
                        # Save transcript before ending call
                        try:
                            self._save_transcript_to_json()
                        except Exception as e:
                            logger.error(f"Error saving transcript after satisfaction: {e}")
                        # Thank patient and end call
                        await self._send_llm_update("Thank you and see you at the clinic!", run_llm=False)
                        # Small delay to ensure message is sent before hanging up
                        import asyncio
                        await asyncio.sleep(1.0)
                        if self.hangup_callback:
                            result = self.hangup_callback()
                            if hasattr(result, "__await__"):
                                await result
                        return
                except Exception as e:
                    logger.warning(f"LLM extraction failed: {e}")
            
            # Run fallback extraction if LLM didn't extract key fields
            current_state = self.get_conversation_state()
            if current_state == "COLLECTING_NAME_DOB_EMAIL":
                if not self.patient_email or not self.patient_name or not self.patient_dob:
                    logger.info("Running fallback extraction for missing fields")
                    # Run fallback on conversation history, not just current input
                    conversation_text = " ".join([msg.get("content", "") if isinstance(msg, dict) else str(msg) for msg in self.conversation_history])
                    await self._fallback_extraction(conversation_text)
                else:
                    logger.info("LLM extraction successful, skipping fallback")

            # Re-check state after extraction - fields may have been extracted
            new_state = self.get_conversation_state()
            if new_state != current_state:
                logger.info(f"State transition detected: {current_state} → {new_state}")
                # Acquire lock to prevent LLM from processing during transition
                await self.state_transition_lock.acquire()
                try:
                    logger.info(f"State transition lock acquired - blocking LLM during transition")
                    # Update system prompt for the new state
                    await self.update_system_prompt(new_state)
                    logger.info(f"System prompt updated for new state: {new_state}")
                    
                    # Handle CLASSIFY_PATIENT state transition
                    if new_state == "CLASSIFY_PATIENT":
                        if not hasattr(self, 'classification_prompted') or not self.classification_prompted:
                            self.classification_prompted = True
                            logger.info(f"Transitioning to CLASSIFY_PATIENT - LLM will be triggered by update_system_prompt")
                            return
                    
                    # Handle COLLECTING_DOCTOR state transition
                    elif new_state == "COLLECTING_DOCTOR":
                        if not hasattr(self, 'doctor_prompted') or not self.doctor_prompted:
                            self.doctor_prompted = True
                            logger.info(f"Transitioning to COLLECTING_DOCTOR - LLM will be triggered by update_system_prompt")
                            return
                    
                    # Handle COLLECTING_CLINIC state transition
                    elif new_state == "COLLECTING_CLINIC":
                        if not hasattr(self, 'clinic_prompted') or not self.clinic_prompted:
                            self.clinic_prompted = True
                            logger.info(f"Transitioning to COLLECTING_CLINIC - LLM will be triggered by update_system_prompt")
                            return
                    
                    # Handle SCHEDULING state transition - offer earliest slots
                    elif new_state == "SCHEDULING":
                        logger.info(f"🔍 Entering SCHEDULING state")
                        # Reset scheduling counters
                        if not hasattr(self, 'scheduling_initialized') or not self.scheduling_initialized:
                            self.scheduling_initialized = True
                            self.slots_offer_count = 0
                            self.offered_slots = []
                            self.rejection_count = 0
                            # CRITICAL: Update system prompt to SCHEDULING state immediately
                            # This prevents LLM from asking about clinics or other topics
                            await self.update_system_prompt("SCHEDULING")
                            # Offer earliest slots
                            response = self._offer_earliest_slots()
                            self.llm_generation_blocked = True
                            await self._send_llm_update(response, run_llm=False)
                            logger.info(f"🔍 Offered earliest slots")
                            return
                finally:
                    # Release lock after transition completes - LLM can now process with new state prompt
                    self.state_transition_lock.release()
                    logger.info(f"State transition lock released - LLM can now process with new state: {new_state}")
                
                # Update current_state for rest of function
                current_state = new_state

            # Flow enforcement relies on transition-time forced prompts only.

            # Handle SCHEDULING state logic
            if current_state == "SCHEDULING":
                logger.info(f"Processing SCHEDULING state")
                # Hard block LLM during deterministic scheduling to avoid generative apologies/context
                self.llm_generation_blocked = True
                user_lower = user_input.lower().strip()
                # Normalized string for fuzzy checks (handles ASR quirks like 'No Tokyo Maya' for 'Not okay, Maya')
                import re as _re
                user_norm = _re.sub(r"[^a-z]", "", user_lower)
                
                # PRIORITY 0.5: Check for rejections FIRST and block LLM immediately
                # This prevents LLM from generating responses about clinics or other topics
                rejection_keywords = [
                    "not ok", "not okay", "notok", "not okay with", "not ok with",
                    "don't want", "dont want", "don't like", "dont like",
                    "no thanks", "no thank you", "not interested", "not good",
                    "doesn't work", "doesnt work", "won't work", "wont work",
                    "can't do", "cant do", "cannot do",
                    "not available", "not free", "busy",
                    "reject", "decline", "refuse",
                    "not ok with either", "not okay with either",
                    "not ok with both", "not okay with both",
                    "not ok with those", "not okay with those",
                    "not ok with them", "not okay with them",
                    "not ok with it", "not okay with it",
                    "not ok with this", "not okay with this",
                    "not ok with that", "not okay with that",
                    "not ok with these", "not okay with these",
                    "not ok with all", "not okay with all",
                    "not ok with any", "not okay with any",
                    "not ok with none", "not okay with none",
                    "not ok with neither", "not okay with neither",
                    "not ok with both of them", "not okay with both of them",
                    "not ok with either of them", "not okay with either of them",
                    "not ok with either of those", "not okay with either of those",
                    "not ok with both of those", "not okay with both of those",
                    "not ok with all of them", "not okay with all of them",
                    "not ok with all of those", "not okay with all of those",
                    "not ok with any of them", "not okay with any of them",
                    "not ok with any of those", "not okay with any of those",
                    "not ok with none of them", "not okay with none of them",
                    "not ok with none of those", "not okay with none of those",
                    "not ok with neither of them", "not okay with neither of them",
                    "not ok with neither of those", "not okay with neither of those",
                    "not ok with it either", "not okay with it either",
                    "not ok with this either", "not okay with this either",
                    "not ok with that either", "not okay with that either",
                    "not ok with these either", "not okay with these either",
                    "not ok with those either", "not okay with those either",
                    "not ok with them either", "not okay with them either",
                    "not ok with all either", "not okay with all either",
                    "not ok with any either", "not okay with any either",
                    "not ok with none either", "not okay with none either",
                    "not ok with neither either", "not okay with neither either",
                    "not ok with both either", "not okay with both either",
                    "not ok with it as well", "not okay with it as well",
                    "not ok with this as well", "not okay with this as well",
                    "not ok with that as well", "not okay with that as well",
                    "not ok with these as well", "not okay with these as well",
                    "not ok with those as well", "not okay with those as well",
                    "not ok with them as well", "not okay with them as well",
                    "not ok with all as well", "not okay with all as well",
                    "not ok with any as well", "not okay with any as well",
                    "not ok with none as well", "not okay with none as well",
                    "not ok with neither as well", "not okay with neither as well",
                    "not ok with both as well", "not okay with both as well",
                    "notokaymaam", "notokmaam",
                    "notokeymaya",
                    "notokaimaya",
                    "notokmaya", "notokmya",
                    "notokaymeya",
                    "notokwithit", "imnotokwithit",
                    "notokwiththis",
                    "notokyomaya", "notokyomaia", "notokyomya",
                ]
                fuzzy_rejection_norms = [
                    "not ok", "not okay", "notok", "not okay with", "not ok with",
                    "dont want", "dont like", "no thanks", "not interested",
                    "doesnt work", "wont work", "cant do", "cannot do",
                    "not available", "not free", "busy", "reject", "decline",
                ]
                # Check for rejection IMMEDIATELY and block LLM before any other processing
                # This prevents LLM from generating responses about clinics or other topics
                is_rejection_early = (
                    any(keyword in user_lower for keyword in rejection_keywords)
                    or any(token in user_norm for token in fuzzy_rejection_norms)
                )
                if is_rejection_early and not getattr(self, 'awaiting_preferred_date', False) and not getattr(self, 'awaiting_period_choice', False):
                    # Block LLM IMMEDIATELY to prevent it from generating about clinics
                    self.llm_generation_blocked = True
                    logger.info("Early rejection detected - blocking LLM immediately to prevent clinic questions")

                # Hard guard: if appointment is already booked, suppress any further LLM output in this state
                if getattr(self, "appointment_booked", False):
                    logger.info("Appointment already booked; suppressing additional scheduling responses")
                    self.llm_generation_blocked = True
                    return

                # PRIORITY 0: Check if user provided BOTH date AND time (full slot) - book immediately
                import re
                # Time pattern must include either AM/PM or a colon (to avoid matching years like "2025")
                # Pattern 1: "9 AM", "9:30 PM", etc. (with AM/PM)
                time_pattern_ampm = re.compile(r'\b(\d{1,2})(?::(\d{2}))?\s*(AM|PM|am|pm)\b', re.IGNORECASE)
                # Pattern 2: "9:30", "14:30" (with colon, no AM/PM)
                time_pattern_colon = re.compile(r'\b(\d{1,2}):(\d{2})\b', re.IGNORECASE)
                time_match = time_pattern_ampm.search(user_input) or time_pattern_colon.search(user_input)
                parsed_date = self._parse_date_only(user_input) if user_input else None
                
                # PRIORITY 0.25: If user provides a date that matches our offered slots date, they might be selecting
                # Don't treat this as a rejection or new date request - check if they're selecting from offered slots
                if parsed_date and not time_match and hasattr(self, 'offered_slots') and self.offered_slots:
                    # Check if the date matches any of our offered slots
                    offered_date = None
                    for slot in self.offered_slots:
                        if slot.get('date') == parsed_date:
                            offered_date = parsed_date
                            break
                    
                    if offered_date:
                        # User provided the same date as our offered slots - they might be trying to select
                        # Ask them to pick from the offered slots, don't treat as rejection
                        logger.info(f"User provided date matching offered slots date: {parsed_date} - treating as selection attempt, not rejection")
                        # Don't increment rejection count or ask for new date
                        # Instead, remind them of the offered slots
                        slot_list = []
                        for i, slot in enumerate(self.offered_slots, 1):
                            slot_list.append(f"{i}. {self._to_speech_date(slot['date'])} at {self._to_ampm(slot['start_time'])}")
                        reminder = f"I've already offered you these slots: {', '.join(slot_list)}. Which one would you like?"
                        self.llm_generation_blocked = True
                        await self._send_llm_update(reminder, run_llm=False)
                        return
                
                if time_match and parsed_date:
                    # User provided full date+time - try immediate booking
                    logger.info(f"User specified full slot: {parsed_date} + time")
                    # Handle both patterns
                    if time_pattern_ampm.search(user_input):
                        match = time_pattern_ampm.search(user_input)
                        hh = match.group(1)
                        mm = match.group(2) or '00'
                        ampm = (match.group(3) or '').lower()
                    else:
                        match = time_pattern_colon.search(user_input)
                        hh = match.group(1)
                        mm = match.group(2)
                        ampm = ''  # 24-hour format
                    try:
                        h = int(hh)
                        m = int(mm)
                        if ampm in ['am','pm']:
                            if ampm == 'pm' and h < 12:
                                h += 12
                            if ampm == 'am' and h == 12:
                                h = 0
                        start_time_24 = f"{h:02d}:{m:02d}"
                    except Exception:
                        start_time_24 = None
                    
                    if start_time_24:
                        slots = self.get_available_slots(self.patient_doctor, self.patient_type) or []
                        exact = None
                        for s in slots:
                            if s.get('date') == parsed_date and s.get('start_time') == start_time_24:
                                exact = s
                                break
                        if exact:
                            # CRITICAL: Block LLM generation IMMEDIATELY when exact slot is found
                            # This prevents LLM from generating contradictory responses
                            self.llm_generation_blocked = True
                            logger.info(f"Found exact slot match, blocking LLM generation before booking")
                            
                            # CRITICAL: Update LLM context IMMEDIATELY BEFORE booking
                            # This ensures the LLM knows the slot is being booked and won't generate "unavailable" responses
                            # We add the user's request to context first, then update with booking confirmation after
                            if self.pipeline_task:
                                from pipecat.frames.frames import LLMMessagesUpdateFrame
                                # Add user's request to context immediately so LLM knows what they asked for
                                user_request_message = [{"role": "user", "content": user_input}]
                                update_frame = LLMMessagesUpdateFrame(messages=user_request_message, run_llm=False)
                                await self.pipeline_task.queue_frame(update_frame)
                                # Small delay to ensure context update is processed before booking
                                import asyncio
                                await asyncio.sleep(0.2)
                            
                            success = self.book_appointment_slot(self.patient_doctor, exact['date'], exact['start_time'], self.patient_name)
                            if success:
                                self.appointment_slot = f"{self._to_speech_date(exact['date'])} at {self._to_ampm(exact['start_time'])}"
                                self.appointment_booked = True
                                self.awaiting_preferred_date = False
                                self.awaiting_period_choice = False
                                self.preferred_date = None
                                # Reset rejection count since we successfully booked
                                if hasattr(self, 'rejection_count'):
                                    self.rejection_count = 0
                                
                                # CRITICAL: Update LLM context IMMEDIATELY with booking confirmation
                                # This must happen BEFORE the LLM can generate any response
                                # The LLM pipeline processes user input automatically, so we need to update context
                                # immediately to prevent it from generating "slot unavailable" responses
                                booking_confirmation = f"Appointment successfully booked for {self._to_speech_date(exact['date'])} at {self._to_ampm(exact['start_time'])}. The slot is confirmed and available."
                                if self.pipeline_task:
                                    from pipecat.frames.frames import LLMMessagesUpdateFrame
                                    # Add booking confirmation to context immediately
                                    # This ensures LLM knows the slot was successfully booked
                                    booking_messages = [
                                        {"role": "assistant", "content": booking_confirmation}
                                    ]
                                    update_frame = LLMMessagesUpdateFrame(messages=booking_messages, run_llm=False)
                                    await self.pipeline_task.queue_frame(update_frame)
                                    # Critical: Wait longer to ensure context update is fully processed
                                    # This prevents LLM from generating based on stale context
                                    import asyncio
                                    await asyncio.sleep(0.5)
                                
                                # Actually send confirmations
                                try:
                                    await self.send_confirmations()
                                except Exception as e:
                                    logger.error(f"Error sending confirmations after booking: {e}")
                                
                                # Send the confirmation message and add to LLM context (with run_llm=False) so LLM knows what was said
                                # but doesn't generate a response yet
                                response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                                if self.pipeline_task:
                                    from pipecat.frames.frames import TextFrame, LLMMessagesUpdateFrame
                                    cleaned_message = self._clean_markdown_for_tts(response)
                                    # Add confirmation to LLM context with run_llm=False so LLM knows what was said
                                    confirmation_context = [{"role": "assistant", "content": cleaned_message}]
                                    update_frame = LLMMessagesUpdateFrame(messages=confirmation_context, run_llm=False)
                                    await self.pipeline_task.queue_frame(update_frame)
                                    # Also send to TTS
                                    await self.pipeline_task.queue_frame(TextFrame(cleaned_message))
                                logger.info(f"✅ Slot booked: {exact['date']} {exact['start_time']}")
                                
                                # CRITICAL: Set appointment_booked flag IMMEDIATELY to prevent any further LLM generation
                                self.appointment_booked = True
                                
                                # Small delay to ensure message is fully spoken before asking insurance question
                                import asyncio
                                await asyncio.sleep(1.5)  # Reduced delay - just enough for TTS to start
                                # Force state transition to INSURANCE immediately
                                # Explicitly unblock LLM before transitioning to INSURANCE
                                self.llm_generation_blocked = False
                                await self.update_system_prompt("INSURANCE")
                                # Explicitly trigger LLM run to ask insurance question immediately
                                # The system prompt explicitly tells LLM NOT to repeat the confirmation message
                                await self._trigger_llm_run()
                                return
                            else:
                                # Booking failed - unblock LLM to handle this case
                                self.llm_generation_blocked = False
                                logger.warning(f"Slot found but booking failed: {exact['date']} {exact['start_time']}")
                
                # PRIORITY 1: If awaiting preferred date, handle that first (only if no time was provided)
                if getattr(self, 'awaiting_preferred_date', False) and not time_match:
                    if parsed_date:
                        # CRITICAL: Block LLM BEFORE setting flags to prevent it from generating the period question
                        self.llm_generation_blocked = True
                        
                        # CRITICAL: Update LLM context immediately to prevent it from generating responses
                        # about dates being in the future or needing to check with services
                        if self.pipeline_task:
                            from pipecat.frames.frames import LLMMessagesUpdateFrame
                            # Add user's date request to context immediately so LLM knows system is handling it
                            date_message = [{"role": "user", "content": user_input}]
                            update_frame = LLMMessagesUpdateFrame(messages=date_message, run_llm=False)
                            await self.pipeline_task.queue_frame(update_frame)
                            # Small delay to ensure context update is processed
                            import asyncio
                            await asyncio.sleep(0.1)
                        
                        self.preferred_date = parsed_date
                        self.awaiting_preferred_date = False
                        self.awaiting_period_choice = True
                        ask_period = f"Do you prefer morning, afternoon, or evening slots on {self._to_speech_date(parsed_date)}?"
                        await self._send_llm_update(ask_period, run_llm=False)
                        logger.info(f"Date parsed: {parsed_date}, asking for period")
                        return
                    else:
                        reprompt_date = "I didn't catch the date. Please tell me the date you prefer (e.g., November 12, 2025)."
                        self.llm_generation_blocked = True
                        await self._send_llm_update(reprompt_date, run_llm=False)
                        return
                
                # PRIORITY 1.5: If user provides a date (without time) and we don't have preferred_date set yet, capture it
                # This handles cases where user says "November 13th" then "Evening slots" in separate turns
                if parsed_date and not time_match and not getattr(self, 'preferred_date', None):
                    # CRITICAL: Block LLM and update context immediately to prevent it from generating responses
                    # about dates being in the future or needing to check with services
                    self.llm_generation_blocked = True
                    
                    if self.pipeline_task:
                        from pipecat.frames.frames import LLMMessagesUpdateFrame
                        # Add user's date request to context immediately so LLM knows system is handling it
                        date_message = [{"role": "user", "content": user_input}]
                        update_frame = LLMMessagesUpdateFrame(messages=date_message, run_llm=False)
                        await self.pipeline_task.queue_frame(update_frame)
                        # Small delay to ensure context update is processed
                        import asyncio
                        await asyncio.sleep(0.1)
                    self.preferred_date = parsed_date
                    self.awaiting_period_choice = True
                    ask_period = f"Do you prefer morning, afternoon, or evening slots on {self._to_speech_date(parsed_date)}?"
                    await self._send_llm_update(ask_period, run_llm=False)
                    logger.info(f"Date captured from input: {parsed_date}, asking for period")
                    return

                # PRIORITY 2: If awaiting period choice OR user says a period when we have a preferred_date, handle it
                # Check if we have a preferred_date and user mentioned a period (morning/afternoon/evening)
                preferred_date = getattr(self, 'preferred_date', None)
                awaiting_period = getattr(self, 'awaiting_period_choice', False)
                
                if preferred_date or awaiting_period:
                    lower = user_input.lower()
                    chosen_period = None
                    if any(k in lower for k in ["morning", "morn"]):
                        chosen_period = "morning"
                    elif any(k in lower for k in ["afternoon", "noon", "after noon"]):
                        chosen_period = "afternoon"
                    elif any(k in lower for k in ["evening", "even"]):
                        chosen_period = "evening"
                    
                    if chosen_period:
                        # CRITICAL: Block LLM IMMEDIATELY when period is detected to prevent it from generating wrong slots
                        self.llm_generation_blocked = True
                        # If we have a preferred_date, use it; otherwise try to extract date from input
                        date_to_use = preferred_date
                        if not date_to_use:
                            date_to_use = self._parse_date_only(user_input)
                        
                        if date_to_use:
                            # Set preferred_date if not already set
                            if not preferred_date:
                                self.preferred_date = date_to_use
                            
                            slots = self._filter_slots_by_period(date_to_use, chosen_period)
                            if not slots:
                                try_another = f"I don't have any available {chosen_period} slots on {self._to_speech_date(date_to_use)}. Please choose a different period: morning, afternoon, or evening."
                                self.llm_generation_blocked = True
                                await self._send_llm_update(try_another, run_llm=False)
                                return
                            # Present all available slots for that date/period
                            slot_text = []
                            for s in slots:
                                slot_text.append(f"{self._to_speech_date(s['date'])} at {self._to_ampm(s['start_time'])}")
                            self.offered_slots = slots
                            # Do not increment slots_offer_count here; this is a separate flow
                            self.awaiting_period_choice = False
                            listed = ", ".join(slot_text)
                            response = f"Here are the available {chosen_period} slots on {self._to_speech_date(date_to_use)}: {listed}. Which one would you like?"
                            # CRITICAL: Block LLM BEFORE offering slots to prevent contradictory responses
                            self.llm_generation_blocked = True
                            # IMPORTANT: Add the slots to LLM context so it knows what slots we actually found
                            # This prevents LLM from generating wrong/fake slots
                            await self._send_llm_update(response, run_llm=False)
                            # Force system prompt update to reinforce we're still in SCHEDULING state
                            # This prevents LLM from prematurely moving to INSURANCE
                            # IMPORTANT: Keep LLM blocked after updating system prompt
                            await self.update_system_prompt("SCHEDULING")
                            self.llm_generation_blocked = True  # Re-enforce blocking after system prompt update
                            logger.info(f"✅ Offered {chosen_period} slots for {date_to_use}: {len(slots)} slots")
                            return
                        elif awaiting_period:
                            # We're awaiting period but no date found - ask for date
                            ask_date = "I need a date first. What date would you prefer for your appointment?"
                            self.llm_generation_blocked = True
                            await self._send_llm_update(ask_date, run_llm=False)
                            self.awaiting_preferred_date = True
                            return
                    
                    # If awaiting period but user just repeated the date (no period detected), re-ask for period
                    if awaiting_period and not chosen_period and parsed_date:
                        # User repeated the date - re-ask for period preference
                        ask_period = (
                            f"I have {self._to_speech_date(preferred_date or parsed_date)}. "
                            "Do you prefer morning, afternoon, or evening slots?"
                        )
                        self.llm_generation_blocked = True
                        await self._send_llm_update(ask_period, run_llm=False)
                        logger.info(
                            "User repeated date while awaiting period - re-asking for period preference"
                        )
                        return

                # If we are in SCHEDULING and haven't offered any slots yet, do it now
                # This ensures earliest slots are offered even if we didn't catch the exact
                # state transition moment (prevents LLM from speaking first).
                if (not hasattr(self, 'slots_offer_count') or self.slots_offer_count == 0) and self.patient_doctor and self.patient_type:
                    response = self._offer_earliest_slots()
                    self.llm_generation_blocked = True
                    await self._send_llm_update(response, run_llm=False)
                    logger.info("Offered earliest slots (guard in SCHEDULING)")
                    return
                
                # Don't check for rejection if user provided a full date+time (PRIORITY 0 should have handled it)
                # Only check for rejection if we're not in the preferred date/period flow
                is_rejection = False
                # Define rejection keywords outside the conditional to avoid scope issues
                rejection_keywords = [
                    "no",
                    "nope",
                    "neither",
                    "none",
                    "none of them",
                    "not ok",
                    "not okay",
                    "not good",
                    "not suitable",
                    "dont work",
                    "doesnt work",
                    "dont like",
                    "don't like",
                    "another",
                    "different",
                    "other",
                    "next",
                    "more options",
                    "more slots",
                    "show me more",
                ]
                # Fuzzy ASR variants that commonly appear
                fuzzy_rejection_norms = [
                    "notokmaya", "notokaymaya", "notokmy", "notokaymy",
                    "nottokhimaya", "nottokhimiya", "nottokimaya",
                    "notokhimaya", "notokhimaia",
                    "notokmaya", "notokaymya",
                    "notto",  # short cut-off of 'not okay'
                    "notok", "notokay",
                    "notkhimaya", "notkimaya",
                    "notokmeya",
                    "notokaymaam", "notokmaam",
                    "notokeymaya",
                    "notokaimaya",
                    "notokmaya", "notokmya",
                    "notokaymeya",
                    "notokwithit", "imnotokwithit",
                    "notokwiththis",
                    # Common mishear: 'No Tokyo Maya' → 'not okay maya'
                    "notokyomaya", "notokyomaia", "notokyomya",
                ]
                # Only check for rejection if we're not in the preferred date/period flow
                if not (time_match and parsed_date) and not getattr(self, 'awaiting_preferred_date', False) and not getattr(self, 'awaiting_period_choice', False):
                    is_rejection = (
                        any(keyword in user_lower for keyword in rejection_keywords)
                        or any(token in user_norm for token in fuzzy_rejection_norms)
                    )
                
                if is_rejection:
                    # CRITICAL: Ensure system prompt is in SCHEDULING state before handling rejection
                    # This prevents LLM from asking about clinics or other topics
                    await self.update_system_prompt("SCHEDULING")
                    # Increment rejection counter
                    if not hasattr(self, 'rejection_count'):
                        self.rejection_count = 0
                    self.rejection_count += 1
                    # After 2 rejections, ask for a preferred date instead of offering more
                    if self.rejection_count >= 2:
                        self.awaiting_preferred_date = True
                        self.preferred_date = None
                        self.awaiting_period_choice = False
                        prompt = "Which date would you prefer for your appointment?"
                        self.llm_generation_blocked = True
                        await self._send_llm_update(prompt, run_llm=False)
                        logger.info("Rejections capped; asking for preferred slot")
                        return
                    # Otherwise, offer 2 more slots
                    response = self._offer_more_slots()
                    if response:
                        self.llm_generation_blocked = True
                        await self._send_llm_update(response, run_llm=False)
                        logger.info(f"Offered more slots after rejection ({self.rejection_count})")
                        return
                
                # Check if user mentioned ONLY a time (no date) - use preferred_date if set
                # This handles cases like "9 AM" after we've already asked for and set preferred_date
                # But only if we have a valid time pattern (AM/PM or colon)
                if time_match and not parsed_date and getattr(self, 'preferred_date', None):
                    # User provided time only, use preferred_date
                    logger.info(f"User specified time only, using preferred_date: {self.preferred_date}")
                    # Handle both patterns
                    if time_pattern_ampm.search(user_input):
                        match = time_pattern_ampm.search(user_input)
                        hh = match.group(1)
                        mm = match.group(2) or '00'
                        ampm = (match.group(3) or '').lower()
                    else:
                        match = time_pattern_colon.search(user_input)
                        hh = match.group(1)
                        mm = match.group(2)
                        ampm = ''  # 24-hour format
                    try:
                        h = int(hh)
                        m = int(mm)
                        if ampm in ['am','pm']:
                            if ampm == 'pm' and h < 12:
                                h += 12
                            if ampm == 'am' and h == 12:
                                h = 0
                        start_time_24 = f"{h:02d}:{m:02d}"
                    except Exception:
                        start_time_24 = None

                    if start_time_24:
                        slots = self.get_available_slots(self.patient_doctor, self.patient_type) or []
                        exact = None
                        for s in slots:
                            if s.get('date') == self.preferred_date and s.get('start_time') == start_time_24:
                                exact = s
                                break
                        if exact:
                            # CRITICAL: Block LLM generation IMMEDIATELY when exact slot is found
                            # This prevents LLM from generating contradictory responses
                            self.llm_generation_blocked = True
                            logger.info(f"Found exact slot match with preferred_date, blocking LLM generation before booking")
                            
                            success = self.book_appointment_slot(self.patient_doctor, exact['date'], exact['start_time'], self.patient_name)
                            if success:
                                self.appointment_slot = f"{self._to_speech_date(exact['date'])} at {self._to_ampm(exact['start_time'])}"
                                self.appointment_booked = True
                                self.awaiting_preferred_date = False
                                self.awaiting_period_choice = False
                                self.preferred_date = None
                                # Reset rejection count since we successfully booked
                                if hasattr(self, 'rejection_count'):
                                    self.rejection_count = 0
                                # Actually send confirmations
                                try:
                                    await self.send_confirmations()
                                except Exception as e:
                                    logger.error(f"Error sending confirmations after booking: {e}")
                                # CRITICAL: Set appointment_booked flag BEFORE sending update so LLM context includes booking confirmation
                                # This prevents LLM from generating "slot isn't available" after successful booking
                                self.appointment_booked = True
                                # Send the confirmation message and add to LLM context (with run_llm=False) so LLM knows what was said
                                # but doesn't generate a response yet
                                response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                                if self.pipeline_task:
                                    from pipecat.frames.frames import TextFrame, LLMMessagesUpdateFrame
                                    cleaned_message = self._clean_markdown_for_tts(response)
                                    # Add confirmation to LLM context with run_llm=False so LLM knows what was said
                                    confirmation_context = [{"role": "assistant", "content": cleaned_message}]
                                    update_frame = LLMMessagesUpdateFrame(messages=confirmation_context, run_llm=False)
                                    await self.pipeline_task.queue_frame(update_frame)
                                    # Also send to TTS
                                    await self.pipeline_task.queue_frame(TextFrame(cleaned_message))
                                logger.info(f"✅ Slot booked: {exact['date']} {exact['start_time']}")
                                # Small delay to ensure message is fully spoken before asking insurance question
                                import asyncio
                                await asyncio.sleep(1.5)  # Reduced delay - just enough for TTS to start
                                # Force state transition to INSURANCE immediately
                                # Explicitly unblock LLM before transitioning to INSURANCE
                                self.llm_generation_blocked = False
                                await self.update_system_prompt("INSURANCE")
                                # Explicitly trigger LLM run to ask insurance question immediately
                                # The system prompt explicitly tells LLM NOT to repeat the confirmation message
                                await self._trigger_llm_run()
                                return
                            else:
                                # Booking failed - unblock LLM to handle this case
                                self.llm_generation_blocked = False
                                logger.warning(f"Slot found but booking failed: {exact['date']} {exact['start_time']}")
                                # If booking failed, let the main scheduling logic handle it
                                # Don't fall back to removed handle_preferred_slot

                # (Moved date/period handling earlier for higher priority)
                
                # Check if user selected by number (1, 2, first, second, etc.) - works independently
                if hasattr(self, 'offered_slots') and self.offered_slots:
                    import re
                    # Look for number patterns: "1", "2", "first", "second", "third", etc.
                    number_match = re.search(r'\b(\d+)\b|first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth', user_lower)
                    if number_match:
                        slot_index = None
                        if number_match.group(1):  # Numeric match (1, 2, 3...)
                            slot_index = int(number_match.group(1)) - 1  # Convert to 0-based index
                        else:  # Word match (first, second, etc.)
                            number_words = ["first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth", "ninth", "tenth"]
                            matched_word = number_match.group(0)
                            if matched_word in number_words:
                                slot_index = number_words.index(matched_word)
                        
                        if slot_index is not None and 0 <= slot_index < len(self.offered_slots):
                            selected_slot = self.offered_slots[slot_index]
                            # CRITICAL: Block LLM generation IMMEDIATELY when slot is selected
                            # This prevents LLM from generating contradictory responses
                            self.llm_generation_blocked = True
                            logger.info(f"Slot selected by number/index, blocking LLM generation before booking")
                            
                            success = self.book_appointment_slot(
                                self.patient_doctor,
                                selected_slot['date'],
                                selected_slot['start_time'],
                                self.patient_name
                            )
                            if success:
                                self.appointment_slot = f"{self._to_speech_date(selected_slot['date'])} at {self._to_ampm(selected_slot['start_time'])}"
                                self.appointment_booked = True
                                # Actually send confirmations
                                try:
                                    await self.send_confirmations()
                                except Exception as e:
                                    logger.error(f"Error sending confirmations after booking: {e}")
                                # Send the confirmation message and add to LLM context (with run_llm=False) so LLM knows what was said
                                # but doesn't generate a response yet
                                response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                                if self.pipeline_task:
                                    from pipecat.frames.frames import TextFrame, LLMMessagesUpdateFrame
                                    cleaned_message = self._clean_markdown_for_tts(response)
                                    # Add confirmation to LLM context with run_llm=False so LLM knows what was said
                                    confirmation_context = [{"role": "assistant", "content": cleaned_message}]
                                    update_frame = LLMMessagesUpdateFrame(messages=confirmation_context, run_llm=False)
                                    await self.pipeline_task.queue_frame(update_frame)
                                    # Also send to TTS
                                    await self.pipeline_task.queue_frame(TextFrame(cleaned_message))
                                logger.info(f"Slot booked by number: {selected_slot['date']} {selected_slot['start_time']}")
                                # Small delay to ensure message is fully spoken before asking insurance question
                                import asyncio
                                await asyncio.sleep(1.5)  # Reduced delay - just enough for TTS to start
                                # Force state transition to INSURANCE immediately
                                # Explicitly unblock LLM before transitioning to INSURANCE
                                self.llm_generation_blocked = False
                                await self.update_system_prompt("INSURANCE")
                                # Explicitly trigger LLM run to ask insurance question
                                # The system prompt explicitly tells LLM NOT to repeat the confirmation message
                                await self._trigger_llm_run()
                            else:
                                # Booking failed - unblock LLM to handle this case
                                self.llm_generation_blocked = False
                                logger.warning(f"Slot selection by number failed to book: {selected_slot['date']} {selected_slot['start_time']}")
                        return
                
                # Check if user confirmed a slot or selected by number
                confirmation_keywords = ["yes", "yeah", "yep", "sure", "okay", "ok", "that works", "sounds good", "confirmed", "book it"]
                if any(keyword in user_lower for keyword in confirmation_keywords):
                    # User confirmed - extract the slot they selected
                    # 1) If we have a pending exact slot (from preferred time), book that
                    if hasattr(self, 'pending_exact_slot') and self.pending_exact_slot:
                        d = self.pending_exact_slot.get('date')
                        t = self.pending_exact_slot.get('start_time')
                        # CRITICAL: Block LLM generation IMMEDIATELY when pending slot is confirmed
                        # This prevents LLM from generating contradictory responses
                        self.llm_generation_blocked = True
                        logger.info(f"Pending exact slot confirmed, blocking LLM generation before booking")
                        
                        success = self.book_appointment_slot(self.patient_doctor, d, t, self.patient_name)
                        if success:
                            self.appointment_slot = f"{self._to_speech_date(d)} at {self._to_ampm(t)}"
                            self.appointment_booked = True
                            self.pending_exact_slot = None
                            # Actually send confirmations
                            try:
                                await self.send_confirmations()
                            except Exception as e:
                                logger.error(f"Error sending confirmations after booking: {e}")
                            response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                            await self._send_llm_update(response, run_llm=False)
                            logger.info(f"Slot booked: {d} {t}")
                            # Small delay to ensure message is fully sent before updating system prompt
                            import asyncio
                            await asyncio.sleep(0.5)
                            # Force state transition to INSURANCE immediately
                            await self.update_system_prompt("INSURANCE")
                            # Keep LLM blocked until user responds
                            self.llm_generation_blocked = True
                            return
                        else:
                            # Booking failed - unblock LLM to handle this case
                            self.llm_generation_blocked = False
                            logger.warning(f"Pending exact slot booking failed: {d} {t}")
                            # Fall back to alternatives if booking failed
                            response = "I'm sorry, there was an issue booking that slot. Let me offer you other options."
                            self.llm_generation_blocked = True
                            await self._send_llm_update(response, run_llm=False)
                            return

                    # 2) Try to match one of the offered slots mentioned explicitly by the user
                    for offered_slot in self.offered_slots:
                        slot_str = f"{offered_slot['date']} at {offered_slot['start_time']}"
                        if offered_slot['date'] in user_input and offered_slot['start_time'] in user_input:
                            success = self.book_appointment_slot(
                                self.patient_doctor,
                                offered_slot['date'],
                                offered_slot['start_time'],
                                self.patient_name
                            )
                            if success:
                                self.appointment_slot = f"{self._to_speech_date(offered_slot['date'])} at {self._to_ampm(offered_slot['start_time'])}"
                                self.appointment_booked = True
                                # Actually send confirmations
                                try:
                                    await self.send_confirmations()
                                except Exception as e:
                                    logger.error(f"Error sending confirmations after booking: {e}")
                                response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                                self.llm_generation_blocked = True
                                await self._send_llm_update(response, run_llm=False)
                                logger.info(f"Slot booked: {slot_str}")
                                # Small delay to ensure message is fully sent before updating system prompt
                                import asyncio
                                await asyncio.sleep(0.5)
                                # Force state transition to INSURANCE immediately
                                await self.update_system_prompt("INSURANCE")
                                # Keep LLM blocked until user responds
                                self.llm_generation_blocked = True
                                return
                            else:
                                response = "I'm sorry, there was an issue booking that slot. Let me offer you other options."
                                self.llm_generation_blocked = True
                                await self._send_llm_update(response, run_llm=False)
                                return
            
            # Handle SEND_CONFIRMATIONS state
            elif current_state == "SEND_CONFIRMATIONS":
                logger.info(f"Processing SEND_CONFIRMATIONS state")
                # Defer confirmations until call end; speak deterministic line only
                response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                await self._send_llm_update(response, run_llm=False)
                return
            
            # Handle SATISFACTION state - if satisfaction already collected, end the call
            elif current_state == "SATISFACTION":
                logger.info(f"Processing SATISFACTION state")
                # Allow the LLM to process the user's satisfaction response
                self.llm_generation_blocked = False
                if getattr(self, "awaiting_satisfaction_response", False):
                    self.awaiting_satisfaction_response = False

                # Lightweight normalization so spoken responses like "very happy" map to a number
                if not getattr(self, "satisfaction_collected", False):
                    normalized = user_input.strip().lower()
                    satisfaction_map = {
                        "1": "1",
                        "one": "1",
                        "very happy": "1",
                        "2": "2",
                        "two": "2",
                        "happy": "2",
                        "3": "3",
                        "three": "3",
                        "unhappy": "3",
                    }
                    if normalized in satisfaction_map:
                        self.slot_satisfaction = satisfaction_map[normalized]
                        self.satisfaction_collected = True
                        logger.info(f"Captured satisfaction from direct response: {self.slot_satisfaction}")

                if getattr(self, 'satisfaction_collected', False):
                    self.conversation_ending = True
                    await self.save_partial_data_to_csv()
                    try:
                        if getattr(self, "appointment_booked", False) and not getattr(self, "confirmations_sent", False):
                            await self.send_confirmations()
                    except Exception as e:
                        logger.error(f"Error sending confirmations at closeout: {e}")
                    # Save transcript before ending call
                    try:
                        self._save_transcript_to_json()
                    except Exception as e:
                        logger.error(f"Error saving transcript at satisfaction: {e}")
                    await self._send_llm_update("Thank you and see you at the clinic!", run_llm=False)
                    import asyncio
                    await asyncio.sleep(1.0)
                    if self.hangup_callback:
                        result = self.hangup_callback()
                        if hasattr(result, "__await__"):
                            await result
                    return
                else:
                    # Satisfaction not captured – repeat the question deterministically
                    reprompt = (
                        "I just need a number from one to three for your satisfaction: "
                        "1 for very happy, 2 for happy, or 3 for unhappy."
                    )
                    self.llm_generation_blocked = True
                    self.awaiting_satisfaction_response = True
                    await self._send_llm_update(reprompt, run_llm=False)
                    return

            # Handle CONFIRMATION state - satisfaction collected, end the call
            elif current_state == "CONFIRMATION":
                logger.info(f"Processing CONFIRMATION state - ending call")
                if getattr(self, 'satisfaction_collected', False):
                    self.conversation_ending = True
                    await self.save_partial_data_to_csv()
                    try:
                        if getattr(self, "appointment_booked", False) and not getattr(self, "confirmations_sent", False):
                            await self.send_confirmations()
                    except Exception as e:
                        logger.error(f"Error sending confirmations at closeout: {e}")
                    # Save transcript before ending call
                    try:
                        self._save_transcript_to_json()
                    except Exception as e:
                        logger.error(f"Error saving transcript at confirmation: {e}")
                    # Thank patient and end call
                    await self._send_llm_update("Thank you and see you at the clinic!", run_llm=False)
                    import asyncio
                    await asyncio.sleep(1.0)
                    if self.hangup_callback:
                        result = self.hangup_callback()
                        if hasattr(result, "__await__"):
                            await result
                    return


            # FALLBACK DOCTOR EXTRACTION - Try to extract even when LLM fails
            if not self.patient_doctor and current_state in ["COLLECTING_DOCTOR"]:
                # Only try doctor extraction if the input contains doctor-related keywords
                doctor_keywords = ["doctor", "dr", "barberis", "gupta", "menich", "newman", "rumbyrt", "crosby"]
                if any(keyword in user_input.lower() for keyword in doctor_keywords):
                    validated_doctor = self.patient_scheduler.validate_doctor(user_input)
                    if validated_doctor:
                        self.patient_doctor = validated_doctor
                        logger.info(f"Fallback doctor extraction: '{user_input}' → '{validated_doctor}'")
                        data_updated = True

            # FALLBACK CLINIC EXTRACTION - Try to extract even when LLM fails
            if not self.patient_clinic:
                logger.info(f"Attempting clinic extraction from: '{user_input}', current_state: {current_state}")
                # Try to extract from full conversation history, not just current input
                full_text_for_clinic = user_input
                if hasattr(self, 'conversation_history') and self.conversation_history:
                    # Also check last few turns for clinic mentions
                    for i in range(min(3, len(self.conversation_history))):
                        hist_msg = self.conversation_history[-1-i]
                        if isinstance(hist_msg, dict):
                            full_text_for_clinic += " " + hist_msg.get("content", "")
                        elif isinstance(hist_msg, str):
                            full_text_for_clinic += " " + hist_msg
                # Selection by ordinal number after listing
                import re as _selre
                user_input_lower = full_text_for_clinic.lower()
                num_match = _selre.search(r"\b(1|2|3|4|5|6|7|8|9|10)\b", user_input_lower)
                if num_match and getattr(self, 'offered_slots', None):
                    idx = int(num_match.group(1)) - 1
                    if 0 <= idx < len(self.offered_slots):
                        chosen = self.offered_slots[idx]
                        success = self.book_appointment_slot(self.patient_doctor, chosen['date'], chosen['start_time'], self.patient_name)
                        if success:
                            self.appointment_slot = f"{self._to_speech_date(chosen['date'])} at {self._to_ampm(chosen['start_time'])}"
                            self.appointment_booked = True
                            response = "Appointment confirmation has been sent to your email and phone number. Additionally, please fill out the prerequisite forms to avoid a 30-minute waiting time."
                            self.llm_generation_blocked = True
                            await self._send_llm_update(response, run_llm=False)
                            logger.info(f"Slot booked (ordinal): {chosen['date']} {chosen['start_time']}")
                            return
                
                validated_clinic = self.patient_scheduler.validate_clinic(full_text_for_clinic)
                if validated_clinic:
                    self.patient_clinic = validated_clinic
                    logger.info(f"Fallback clinic extraction: '{full_text_for_clinic}' → '{validated_clinic}'")
                    data_updated = True
                else:
                    # Try common mispronunciations
                    user_input_lower = full_text_for_clinic.lower()
                    clinic_mappings = {
                        "little time": "Littleton (Southwest)",
                        "little time software": "Littleton (Southwest)", 
                        "little tunnels": "Littleton (Southwest)",
                        "little tan west": "Littleton (Southwest)",
                        "little tan": "Littleton (Southwest)",
                        "tan west": "Littleton (Southwest)",
                        "littleton": "Littleton (Southwest)",
                        "boulder": "Boulder",
                        "baldur": "Boulder",  # Common mispronunciation
                        "balder": "Boulder",  # Common mispronunciation
                        "denver central": "Denver (Central)",
                        "denver": "Denver (Central)",
                        "central": "Denver (Central)",
                        "lakewood": "Lakewood (West)",
                        "westminster": "Westminster (North)",
                        "arvada": "Arvada",
                        "harvard": "Denver (Central)"  # Map Harvard to closest clinic
                    }
                    
                    for pronunciation, correct_clinic in clinic_mappings.items():
                        if pronunciation in user_input_lower:
                            self.patient_clinic = correct_clinic
                            logger.info(f"Fallback clinic extraction (mapping): '{pronunciation}' → '{correct_clinic}'")
                            data_updated = True
                            break

            # Check for state transition
            new_state = self.get_conversation_state()
            logger.info(f"State check - Current doctor: {self.patient_doctor}")
            if new_state != current_state:
                logger.info(f"State transition: {current_state} → {new_state}")
                # Acquire lock to prevent LLM from processing during transition
                await self.state_transition_lock.acquire()
                try:
                    logger.info(f"State transition lock acquired (fallback extraction) - blocking LLM during transition")
                    # Update system prompt when state changes
                    logger.info(f"Calling update_system_prompt for state: {new_state}")
                    await self.update_system_prompt(new_state)
                    
                    # Handle CLASSIFY_PATIENT
                    if new_state == "CLASSIFY_PATIENT":
                        # Force the classification question immediately and block LLM this turn
                        question = (
                            "Are you a new patient visiting us for the first time, or are you a returning patient?"
                        )
                        await self._send_llm_update(question, run_llm=False)
                        self.direct_response_pending = True
                        return
                    
                    # Handle SCHEDULING state transition - offer earliest slots
                    elif new_state == "SCHEDULING":
                        logger.info(f"🔍 Entering SCHEDULING state")
                        # Reset scheduling counters
                        if not hasattr(self, 'scheduling_initialized') or not self.scheduling_initialized:
                            self.scheduling_initialized = True
                            self.slots_offer_count = 0
                            self.offered_slots = []
                            # CRITICAL: Update system prompt to SCHEDULING state immediately
                            # This prevents LLM from asking about clinics or other topics
                            await self.update_system_prompt("SCHEDULING")
                            # Offer earliest slots
                            response = self._offer_earliest_slots()
                            self.llm_generation_blocked = True
                            await self._send_llm_update(response, run_llm=False)
                            logger.info(f"🔍 Offered earliest slots")
                        return
                finally:
                    # Release lock after transition completes
                    self.state_transition_lock.release()
                    logger.info(f"State transition lock released (fallback extraction) - LLM can now process with new state: {new_state}")
            else:
                # Same state - let the system prompt handle
                logger.info(f"Same state '{current_state}' - system prompt will handle user input")

        except Exception as e:
            logger.error(f"Error extracting patient info: {e}")


    # Scheduling state machine removed

async def run_bot(transport: BaseTransport, call_sid: str):
    """Run the bot with the given transport and call SID."""
    logger.info(f"Starting Maya - Medical Appointment Booking Bot")

    # Initialize booking handler and guarded LLM service
    booking_handler = AppointmentBookingHandler()
    booking_handler.call_sid = call_sid
    booking_handler.call_start_time = datetime.now()
    llm = GuardedOpenAILLMService(
        api_key=os.getenv("OPENAI_API_KEY"),
        model="gpt-4o-mini",
        booking_handler=booking_handler,
    )
    booking_handler.llm_client = llm
    
    # Azure STT
    stt = AzureSTTService(
        api_key=os.getenv("AZURE_SPEECH_KEY", ""),
        region=os.getenv("AZURE_SPEECH_REGION", ""),
        language=os.getenv("AZURE_SPEECH_LANGUAGE", "en-US"),
    )
    logger.info("Using Azure STT Service")

    tts = CartesiaTTSService(
        api_key=os.getenv("CARTESIA_API_KEY"),
        voice_id="71a7ad14-091c-4e8e-a314-022ece01c121",
    )

    # Start with Maya's medical assistant system prompt
    messages = [
        {
            "role": "system",
            "content": booking_handler.create_system_prompt("GREETING"),
        },
    ]

    context = OpenAILLMContext(messages)
    context_aggregator = llm.create_context_aggregator(context)
    # Store context reference in booking handler for confirmation detection
    booking_handler.llm_context = context

    rtvi = RTVIProcessor()

    # Twilio REST hangup callback
    async def _end_call_via_twilio():
        try:
            from twilio.rest import Client
            account_sid = os.getenv("TWILIO_ACCOUNT_SID", "")
            auth_token = os.getenv("TWILIO_AUTH_TOKEN", "")
            if not account_sid or not auth_token or not call_sid:
                logger.error("Missing Twilio credentials or call SID; cannot hang up.")
            else:
                client = Client(account_sid, auth_token)
                client.calls(call_sid).update(status="completed")
                logger.info(f"Twilio call {call_sid} set to completed.")
        except Exception as e:
            logger.error(f"Error ending call via Twilio: {e}")
        finally:
            try:
                await task.cancel()
            except Exception:
                pass
            try:
                close = getattr(transport, "close", None)
                if callable(close):
                    await close()
            except Exception:
                pass

    # Provide the callback to the booking handler
    booking_handler.hangup_callback = _end_call_via_twilio

    # Background context extractor to process user input
    context_extractor_task = None

    async def _context_extractor_watcher():
        """Continuously read new user messages from the LLM context and extract fields."""
        last_processed = 0
        try:
            while True:
                try:
                    # Access context messages; process any new ones since last_processed
                    msgs = getattr(context, "_messages", None)
                    if isinstance(msgs, list):
                        for i in range(last_processed, len(msgs)):
                            msg = msgs[i]
                            role = (msg.get("role") if isinstance(msg, dict) else getattr(msg, "role", None))
                            content = (msg.get("content") if isinstance(msg, dict) else getattr(msg, "content", None))
                            if role == "user" and content:
                                await booking_handler.extract_info_from_input(str(content))
                        last_processed = len(msgs)
                except Exception as e:
                    logger.error(f"Context extractor error: {e}")
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            pass

    pipeline = Pipeline(
        [
            transport.input(),
            rtvi,
            stt,
            context_aggregator.user(),
            llm,
            tts,
            transport.output(),
            context_aggregator.assistant(),
        ]
    )

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_in_sample_rate=16000,
            audio_out_sample_rate=16000,
            enable_metrics=True,
            enable_usage_metrics=True,
            allow_interruptions=True,
        ),
    )

    # Set pipeline task reference in booking handler
    booking_handler.set_pipeline_task(task)

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info(f"Patient connected to Maya - Medical Appointment Booking")
        booking_handler.reset_conversation()
        messages[0] = {"role": "system", "content": booking_handler.create_system_prompt("GREETING")}
        messages.append({"role": "user", "content": "Please start the conversation"})
        booking_handler.greeting_sent = True
        logger.info("About to queue LLMRunFrame for greeting")
        await task.queue_frame(LLMRunFrame())
        logger.info("LLMRunFrame queued")
        nonlocal context_extractor_task
        context_extractor_task = asyncio.create_task(_context_extractor_watcher())

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info(f"Patient disconnected from Maya")
        if booking_handler.patient_name:
            state = booking_handler.get_conversation_state()
            logger.info(f"Call ended - Patient: {booking_handler.patient_name}, State: {state}")
        # On call end, send confirmations if an appointment was booked and not yet sent
        try:
            if getattr(booking_handler, "appointment_booked", False) and not getattr(booking_handler, "confirmations_sent", False):
                logger.info("Sending deferred confirmations now that the call has ended")
                await booking_handler.send_confirmations()
            # Final save to ensure all data is complete before upload
            try:
                await booking_handler._do_csv_save()
            except Exception as e:
                logger.error(f"Error in final CSV save at disconnect: {e}")
            # Always upload CSV snapshot to Azure Blob at disconnect
            try:
                booking_handler._upload_patients_csv_to_blob()
            except Exception as e:
                logger.error(f"Error uploading patients.csv at disconnect: {e}")
            # Save conversation transcript to JSON file
            try:
                booking_handler._save_transcript_to_json()
            except Exception as e:
                logger.error(f"Error saving transcript at disconnect: {e}")
        except Exception as e:
            logger.error(f"Error sending deferred confirmations: {e}")
        if context_extractor_task and not context_extractor_task.done():
            context_extractor_task.cancel()
        await task.cancel()

    runner = PipelineRunner(handle_sigint=False)
    await runner.run(task)


# PostSTTHookProcessor is NOT used in the new architecture
# All processing is done via the background context extractor watcher
# 
# class PostSTTHookProcessor(FrameProcessor):
#     """Intervenes after STT to extract fields, update prompts, detect confirmation, and handle hangup."""
#     def __init__(self, booking_handler: AppointmentBookingHandler, llm_service: OpenAILLMService, messages: List[Dict], hangup_cb: Callable[[], object]):
#         super().__init__()
#         self.booking_handler = booking_handler
#         ... (entire class commented out - using background watcher instead)


# Deleted orphaned PostSTTHookProcessor code here


async def bot(runner_args: RunnerArguments):
    """Main bot entry point for the bot starter."""
    
    transport_type, call_data = await parse_telephony_websocket(runner_args.websocket)
    logger.info(f"Auto-detected transport: {transport_type}")
    
    serializer = TwilioFrameSerializer(
        stream_sid=call_data["stream_id"],
        call_sid=call_data["call_id"],
        account_sid=os.getenv("TWILIO_ACCOUNT_SID", ""),
        auth_token=os.getenv("TWILIO_AUTH_TOKEN", ""),
    )
    
    transport = FastAPIWebsocketTransport(
        websocket=runner_args.websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            vad_analyzer=SileroVADAnalyzer(
                params=VADParams(
                    confidence=0.85,
                    min_volume=0.75,
                    start_secs=0.25,
                    stop_secs=0.9,
                )
            ),
            serializer=serializer,
        ),
    )
    
    await run_bot(transport, call_sid=call_data["call_id"])


if __name__ == "__main__":
    from pipecat.runner.run import main
    main()
