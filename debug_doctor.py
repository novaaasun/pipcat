#!/usr/bin/env python3
"""Debug script to test doctor matching logic"""

doctors = [
    "Dr. Nicole Barberis",
    "Dr. Shikha Gupta", 
    "Dr. Mark Menich",
    "Dr. William 'Bill' Newman",
    "Dr. Jeffrey Rumbyrt",
    "Dr. Kara Crosby",
    "Dr. Anna K Meyer"
]

def test_doctor_matching(input_doctor):
    print(f"Testing: '{input_doctor}'")
    doctor_normalized = input_doctor.replace("Doctor", "Dr.").replace("doctor", "Dr.")
    if not doctor_normalized.startswith("Dr."):
        doctor_normalized = f"Dr. {doctor_normalized}"
    
    print(f"Normalized: '{doctor_normalized}'")
    
    matched_doctor = None
    for doc in doctors:
        # Check if the input contains key parts of the doctor name
        doc_parts = doc.lower().replace("dr.", "").replace("doctor", "").strip().split()
        input_parts = doctor_normalized.lower().replace("dr.", "").replace("doctor", "").strip().split()
        
        # Check if any significant part matches
        matches = [part for part in input_parts if len(part) > 2 and part in doc.lower()]
        print(f"  {doc}: doc_parts={doc_parts}, input_parts={input_parts}, matches={matches}")
        
        if matches:
            matched_doctor = doc
            break
    
    print(f"Result: {matched_doctor}")
    print()
    return matched_doctor

# Test cases
test_cases = [
    "Shikha Gupta",
    "Dr. Shikha Gupta", 
    "Doctor Shikha Gupta",
    "Nicole Barberis",
    "Jeffrey Rumbyrt",
    "Kara Crosby"
]

for test_case in test_cases:
    test_doctor_matching(test_case)
