#!/usr/bin/env python3
"""
Test script to verify conversation state synchronization
"""

from bot import AppointmentBookingHandler

def test_conversation_states():
    """Test that all conversation states are properly synchronized"""
    
    print("🧪 Testing Conversation State Synchronization")
    print("=" * 50)
    
    # Initialize the booking handler
    booking_handler = AppointmentBookingHandler()
    
    # Test initial state
    initial_state = booking_handler.get_conversation_state()
    print(f"Initial state: {initial_state}")
    assert initial_state == "GREETING", f"Expected GREETING, got {initial_state}"
    
    # Set greeting as sent first
    booking_handler.greeting_sent = True
    
    # Test state progression
    test_cases = [
        # (field_to_set, expected_state, description)
        (("patient_name", "John Doe"), "COLLECTING_NAME_DOB_EMAIL", "Name set"),
        (("patient_dob", "January 1, 1990"), "COLLECTING_NAME_DOB_EMAIL", "DOB set"),
        (("patient_email", "john@example.com"), "CONFIRMING_EMAIL", "Email set - should go to CONFIRMING_EMAIL"),
        (("email_confirmed", True), "CLASSIFY_PATIENT", "Email confirmed - should go to CLASSIFY_PATIENT"),
        (("patient_type", "NEW_PATIENT"), "COLLECTING_DOCTOR", "Patient type set - should go to COLLECTING_DOCTOR"),
        (("patient_doctor", "Dr. John Smith"), "COLLECTING_CLINIC", "Doctor set - should go to COLLECTING_CLINIC"),
        (("patient_clinic", "Main Clinic"), "SCHEDULING", "Clinic set - should go to SCHEDULING"),
        (("appointment_slot", "2025-10-20 at 09:00"), "SCHEDULING", "Appointment slot set - should stay in SCHEDULING until booked"),
        (("appointment_booked", True), "SEND_CONFIRMATIONS", "Appointment booked - should go to SEND_CONFIRMATIONS"),
    ]
    
    print("\n📋 Testing State Progression:")
    print("-" * 30)
    
    for (field, value), expected_state, description in test_cases:
        # Set the field
        setattr(booking_handler, field, value)
        
        # Check the state
        current_state = booking_handler.get_conversation_state()
        print(f"{description}: {current_state}")
        
        if current_state != expected_state:
            print(f"❌ FAIL: Expected {expected_state}, got {current_state}")
            return False
        else:
            print(f"✅ PASS")
    
    print("\n🔄 Testing Reset Functionality:")
    print("-" * 30)
    
    # Test reset
    booking_handler.reset_conversation()
    reset_state = booking_handler.get_conversation_state()
    print(f"After reset: {reset_state}")
    
    if reset_state != "GREETING":
        print(f"❌ FAIL: Expected GREETING after reset, got {reset_state}")
        return False
    else:
        print("✅ PASS")
    
    print("\n📊 Testing Progress Summary:")
    print("-" * 30)
    
    # Test progress summary
    booking_handler.patient_name = "Jane Doe"
    booking_handler.patient_dob = "January 1, 1990"
    booking_handler.patient_email = "jane@example.com"
    booking_handler.patient_type = "NEW_PATIENT"
    booking_handler.patient_doctor = "Dr. Jane Smith"
    booking_handler.patient_clinic = "Main Clinic"
    booking_handler.appointment_slot = "2025-10-20 at 09:00"
    
    progress = booking_handler.get_progress_summary()
    print(f"Progress summary: {progress}")
    
    expected_fields = ["name", "DOB", "email", "type", "doctor", "clinic", "appointment"]
    for field in expected_fields:
        if field not in progress:
            print(f"❌ FAIL: Missing field '{field}' in progress summary")
            return False
    
    print("✅ PASS - All fields present in progress summary")
    
    print("\n🎯 Testing System Prompt Instructions:")
    print("-" * 30)
    
    # Test system prompt for each state
    states = ["GREETING", "COLLECTING_NAME_DOB_EMAIL", "CLASSIFY_PATIENT", 
              "COLLECTING_DOCTOR", "COLLECTING_CLINIC", "SCHEDULING", "CONFIRMATION"]
    
    for state in states:
        try:
            prompt = booking_handler.create_system_prompt(state)
            if not prompt or len(prompt) < 50:
                print(f"❌ FAIL: System prompt for {state} is too short or empty")
                return False
            print(f"✅ {state}: System prompt generated ({len(prompt)} chars)")
        except Exception as e:
            print(f"❌ FAIL: Error generating system prompt for {state}: {e}")
            return False
    
    print("\n🎉 ALL TESTS PASSED!")
    print("=" * 30)
    print("✅ Conversation states are properly synchronized")
    print("✅ State transitions work correctly")
    print("✅ Reset functionality works")
    print("✅ Progress summary includes all fields")
    print("✅ System prompts generate correctly for all states")
    
    return True

def test_state_instructions():
    """Test that state instructions are properly defined"""
    
    print("\n🧪 Testing State Instructions")
    print("=" * 40)
    
    booking_handler = AppointmentBookingHandler()
    
    # Test that all states have instructions
    states = ["GREETING", "COLLECTING_NAME_DOB_EMAIL", "CLASSIFY_PATIENT", 
              "COLLECTING_DOCTOR", "COLLECTING_CLINIC", "SCHEDULING", "CONFIRMATION"]
    
    for state in states:
        try:
            prompt = booking_handler.create_system_prompt(state)
            if "Continue the conversation naturally" in prompt:
                print(f"❌ FAIL: State {state} has default instruction")
                return False
            print(f"✅ {state}: Has specific instructions")
        except Exception as e:
            print(f"❌ FAIL: Error testing {state}: {e}")
            return False
    
    print("✅ All states have specific instructions")
    return True

if __name__ == "__main__":
    success1 = test_conversation_states()
    success2 = test_state_instructions()
    
    if success1 and success2:
        print("\n🎉 ALL CONVERSATION SYNCHRONIZATION TESTS PASSED!")
        exit(0)
    else:
        print("\n❌ SOME TESTS FAILED!")
        exit(1)
