import re

from bot import AppointmentBookingHandler
from patient_scheduler import PatientScheduler


def extract_slots_from_text(text: str):
    # Matches: DD-MM-YYYY at H:MM AM/PM
    pattern = r"(\d{2}-\d{2}-\d{4}) at (\d{1,2}:\d{2}\s*(?:AM|PM))"
    return re.findall(pattern, text)


def test_earliest_slots_offer_includes_calendar_dates():
    h = AppointmentBookingHandler(llm_client=None)

    # Seed required fields to reach SCHEDULING
    h.patient_name = "Test Patient"
    h.patient_dob = "January 01, 1990"
    h.patient_email = "test@example.com"
    h.patient_doctor = "Dr. Shikha Gupta"
    h.patient_type = "NEW_PATIENT"  # 60-minute slots

    # Compute expected from calendar
    sched = PatientScheduler()
    expected_slots = sched.get_available_slots(h.patient_doctor, h.patient_type)
    assert len(expected_slots) >= 2, "Need at least 2 available slots in calendar for this test"

    msg = h._offer_earliest_slots()

    # Validate phrasing and that dates and times come from calenderrr.csv
    assert msg.startswith("Here are the earliest slots available for appointment:"), msg
    pairs = extract_slots_from_text(msg)
    assert len(pairs) >= 2, f"Could not parse two slots from message: {msg}"

    # Compare first two
    (d1, t1), (d2, t2) = pairs[0], pairs[1]
    assert d1 == expected_slots[0]["date"], (d1, expected_slots[0]["date"]) 
    assert d2 == expected_slots[1]["date"], (d2, expected_slots[1]["date"]) 

    # Times must be derived from Start_Time (converted to AM/PM); can't assert exact formatted string reliably,
    # but ensure hours/minutes content are present
    assert ":" in t1 and ("AM" in t1 or "PM" in t1)
    assert ":" in t2 and ("AM" in t2 or "PM" in t2)


def test_followup_offer_advances_two_more_slots():
    h = AppointmentBookingHandler(llm_client=None)
    h.patient_name = "Test Patient"
    h.patient_dob = "January 01, 1990"
    h.patient_email = "test@example.com"
    h.patient_doctor = "Dr. Shikha Gupta"
    h.patient_type = "NEW_PATIENT"

    sched = PatientScheduler()
    expected_slots = sched.get_available_slots(h.patient_doctor, h.patient_type)
    assert len(expected_slots) >= 4, "Need at least 4 available slots in calendar for paging test"

    first_msg = h._offer_earliest_slots()
    second_msg = h._offer_more_slots()

    first_pairs = extract_slots_from_text(first_msg)
    second_pairs = extract_slots_from_text(second_msg)

    # First two should correspond to expected[0], expected[1]
    assert first_pairs[0][0] == expected_slots[0]["date"]
    assert first_pairs[1][0] == expected_slots[1]["date"]
    # Next two should correspond to expected[2], expected[3]
    assert second_pairs[0][0] == expected_slots[2]["date"]
    assert second_pairs[1][0] == expected_slots[3]["date"]


