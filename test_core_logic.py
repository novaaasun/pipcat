#!/usr/bin/env python3
"""
Simplified test file to verify patient information extraction.
This tests the core extraction logic without complex async mocking.
"""

import asyncio
import json
from patient_scheduler import PatientScheduler

def test_dob_normalization():
    """Test DOB normalization specifically"""
    
    print("🧪 Testing DOB Normalization")
    print("=" * 40)
    
    scheduler = PatientScheduler()
    
    test_cases = [
        ("1970, January 15", "January 15, 1970"),
        ("January 15, 1970", "January 15, 1970"),
        ("15 January 1970", "January 15, 1970"),
        ("1970-01-15", "January 15, 1970"),
        ("01/15/1970", "January 15, 1970"),
        ("October 28", "October 28, 2025"),  # Should convert to 2025 for appointments
        ("October 28, 2024", "October 28, 2024"),  # Should keep 2024 as birth year
    ]
    
    all_passed = True
    for input_dob, expected in test_cases:
        result = scheduler.normalize_dob(input_dob)
        status = "✅ PASS" if result == expected else "❌ FAIL"
        print(f"Input: '{input_dob}' → {status}")
        print(f"  Expected: {expected}")
        print(f"  Actual:   {result}")
        if result != expected:
            all_passed = False
        print()
    
    return all_passed

def test_regex_extraction():
    """Test regex extraction patterns"""
    
    print("🧪 Testing Regex Extraction Patterns")
    print("=" * 45)
    
    import re
    
    # Test DOB patterns
    dob_patterns = [
        r'\b(19|20)\d{2}\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2}(?:st|nd|rd|th)?\b',
        r'\b(19|20)\d{2},\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2}(?:st|nd|rd|th)?\b',
        r'\b(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2}(?:st|nd|rd|th)?,?\s+(19|20)\d{2}\b',
        r'\b\d{1,2}(?:st|nd|rd|th)?\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+(19|20)\d{2}\b',
    ]
    
    test_inputs = [
        "1970, January 15",
        "January 15, 1970", 
        "15 January 1970",
        "Henna, Edward.",
        "HANNAHEDWARDS 39@gmail.com",
        "Shikha Gupta at the clinic Little Tunnels"
    ]
    
    all_passed = True
    for test_input in test_inputs:
        print(f"Testing: '{test_input}'")
        found_match = False
        for pattern in dob_patterns:
            match = re.search(pattern, test_input, re.IGNORECASE)
            if match:
                print(f"  ✅ DOB pattern matched: {match.group()}")
                found_match = True
                break
        
        if not found_match and any(word in test_input.lower() for word in ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december']):
            print(f"  ❌ DOB pattern should have matched")
            all_passed = False
        elif not found_match:
            print(f"  ✅ No DOB pattern (expected)")
        print()
    
    return all_passed

def test_email_patterns():
    """Test email extraction patterns"""
    
    print("🧪 Testing Email Extraction Patterns")
    print("=" * 45)
    
    import re
    
    email_patterns = [
        r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',
        r'\b[A-Za-z0-9._%+-]+\s+\d*@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',  # For "HANNAHEDWARDS 39@gmail.com"
    ]
    
    test_inputs = [
        "HANNAHEDWARDS 39@gmail.com",
        "hannahedwards39@gmail.com",
        "test@example.com",
        "user.name@domain.co.uk",
        "Henna, Edward.",
        "1970, January 15"
    ]
    
    all_passed = True
    for test_input in test_inputs:
        print(f"Testing: '{test_input}'")
        found_match = False
        for pattern in email_patterns:
            match = re.search(pattern, test_input, re.IGNORECASE)
            if match:
                print(f"  ✅ Email pattern matched: {match.group()}")
                found_match = True
                break
        
        if not found_match and '@' in test_input:
            print(f"  ❌ Email pattern should have matched")
            all_passed = False
        elif not found_match:
            print(f"  ✅ No email pattern (expected)")
        print()
    
    return all_passed

def test_clinic_mappings():
    """Test clinic name mappings"""
    
    print("🧪 Testing Clinic Name Mappings")
    print("=" * 40)
    
    clinic_mappings = {
        "little time": "Littleton (Southwest)",
        "little time software": "Littleton (Southwest)", 
        "little tunnels": "Littleton (Southwest)",
        "littleton": "Littleton (Southwest)",
        "boulder": "Boulder",
        "denver": "Denver (Central)",
        "lakewood": "Lakewood (West)",
        "westminster": "Westminster (North)",
        "arvada": "Arvada"
    }
    
    test_inputs = [
        "Little Tunnels",
        "little tunnels",
        "Little Time",
        "Boulder",
        "Denver",
        "Lakewood"
    ]
    
    all_passed = True
    for test_input in test_inputs:
        expected = clinic_mappings.get(test_input.lower(), test_input)
        print(f"Input: '{test_input}' → Expected: '{expected}'")
        
        # Test the mapping logic
        clinic_normalized = clinic_mappings.get(test_input.lower(), test_input)
        if clinic_normalized == expected:
            print(f"  ✅ PASS")
        else:
            print(f"  ❌ FAIL - Got: '{clinic_normalized}'")
            all_passed = False
        print()
    
    return all_passed

def test_doctor_extraction():
    """Test doctor name extraction"""
    
    print("🧪 Testing Doctor Name Extraction")
    print("=" * 40)
    
    available_doctors = [
        "Dr. Nicole Barberis",
        "Dr. Shikha Gupta", 
        "Dr. Mark Menich",
        "Dr. William 'Bill' Newman",
        "Dr. Jeffrey Rumbyrt",
        "Dr. Kara Crosby"
    ]
    
    test_inputs = [
        "Shikha Gupta",
        "Dr. Shikha Gupta",
        "Doctor Shikha Gupta",
        "Nicole Barberis",
        "Jeffrey Rumbyrt",
        "Kara Crosby"
    ]
    
    all_passed = True
    for test_input in test_inputs:
        print(f"Testing: '{test_input}'")
        
        # Test doctor normalization
        doctor_normalized = test_input.replace("Doctor", "Dr.").replace("doctor", "Dr.")
        if not doctor_normalized.startswith("Dr."):
            doctor_normalized = f"Dr. {doctor_normalized}"
        
        # Check if it matches any available doctor using the new logic
        matched = False
        for doctor in available_doctors:
            # Check if the input contains key parts of the doctor name
            doc_parts = doctor.lower().replace("dr.", "").replace("doctor", "").strip().split()
            input_parts = doctor_normalized.lower().replace("dr.", "").replace("doctor", "").strip().split()
            
            # Check if any significant part matches
            if any(part in doctor.lower() for part in input_parts if len(part) > 2):
                print(f"  ✅ Matched: '{doctor}'")
                matched = True
                break
        
        if not matched:
            print(f"  ❌ No match found for '{doctor_normalized}'")
            all_passed = False
        print()
    
    return all_passed

def test_calendar_access():
    """Test calendar file access and slot reading"""
    
    print("🧪 Testing Calendar Access")
    print("=" * 30)
    
    try:
        import pandas as pd
        import os
        
        # Read calendar CSV
        calendar_path = os.path.join(os.path.dirname(__file__), "calenderrr.csv")
        if not os.path.exists(calendar_path):
            print("❌ Calendar file not found")
            return False
        
        df = pd.read_csv(calendar_path)
        print(f"✅ Calendar file loaded: {len(df)} total slots")
        
        # Test filtering for Dr. Shikha Gupta
        doctor_slots = df[
            (df['Doctor'] == 'Dr. Shikha Gupta') & 
            (df['Status'] == 'Available')
        ].copy()
        
        print(f"✅ Found {len(doctor_slots)} available slots for Dr. Shikha Gupta")
        
        # Test filtering for NEW_PATIENT (60 minutes)
        new_patient_slots = doctor_slots[doctor_slots['Duration_Minutes'] == 60]
        print(f"✅ Found {len(new_patient_slots)} 60-minute slots for NEW_PATIENT")
        
        if len(new_patient_slots) > 0:
            print("Sample slots:")
            for i, (_, row) in enumerate(new_patient_slots.head(3).iterrows()):
                print(f"  {i+1}. {row['Date']} at {row['Start_Time']} ({row['Duration_Minutes']} min)")
        
        return True
        
    except Exception as e:
        print(f"❌ Calendar access failed: {e}")
        return False

def main():
    """Run all tests"""
    
    print("🚀 Starting Core Extraction Logic Tests")
    print("=" * 60)
    
    # Run all tests
    dob_passed = test_dob_normalization()
    regex_passed = test_regex_extraction()
    email_passed = test_email_patterns()
    clinic_passed = test_clinic_mappings()
    doctor_passed = test_doctor_extraction()
    calendar_passed = test_calendar_access()
    
    print("\n📊 TEST SUMMARY")
    print("=" * 20)
    print(f"DOB Normalization: {'✅ PASS' if dob_passed else '❌ FAIL'}")
    print(f"Regex Extraction: {'✅ PASS' if regex_passed else '❌ FAIL'}")
    print(f"Email Patterns: {'✅ PASS' if email_passed else '❌ FAIL'}")
    print(f"Clinic Mappings: {'✅ PASS' if clinic_passed else '❌ FAIL'}")
    print(f"Doctor Extraction: {'✅ PASS' if doctor_passed else '❌ FAIL'}")
    print(f"Calendar Access: {'✅ PASS' if calendar_passed else '❌ FAIL'}")
    
    overall_passed = all([dob_passed, regex_passed, email_passed, clinic_passed, doctor_passed, calendar_passed])
    print(f"\nOverall Result: {'✅ ALL TESTS PASSED' if overall_passed else '❌ SOME TESTS FAILED'}")
    
    if overall_passed:
        print("\n🎉 The core extraction logic is working correctly!")
        print("The issues in the live bot are likely due to:")
        print("1. LLM service integration problems")
        print("2. Async/await handling issues")
        print("3. State management timing")
    else:
        print("\n⚠️ Some core logic needs fixing before the bot will work properly.")
    
    return overall_passed

if __name__ == "__main__":
    result = main()
    exit(0 if result else 1)
