import pytest


from bot import AppointmentBookingHandler


@pytest.mark.asyncio
async def test_scheduling_earliest_offers():
    h = AppointmentBookingHandler(llm_client=None)

    # Seed required fields to reach SCHEDULING
    h.patient_name = "Test Patient"
    h.patient_dob = "January 01, 1990"
    h.patient_email = "test@example.com"
    h.patient_doctor = "Dr. Nicole Barberis"
    h.patient_type = "NEW_PATIENT"  # 60-minute slots

    # Ensure calendar read returns slots
    slots = h._read_calendar_slots(h.patient_doctor, h.patient_type)
    assert isinstance(slots, list)
    assert len(slots) > 0

    # Start new scheduling flow
    h._sched_offer_index = 0
    h._sched_rejection_rounds = 0
    msg = h._sched_start_with_earliest()
    assert isinstance(msg, str)
    assert "Here are the earliest slots available for appointment:" in msg

    # User rejects first offer → should offer two more or escalate
    follow = h.process_new_scheduling_turn("no")
    assert isinstance(follow, str)
    assert (
        "two more available slots" in follow
        or "Do you have any preferable slots" in follow
        or "Here are the earliest slots available for appointment:" in follow
    )


@pytest.mark.asyncio
async def test_scheduling_preferred_slot_parse_and_response():
    h = AppointmentBookingHandler(llm_client=None)

    h.patient_name = "Test Patient"
    h.patient_dob = "January 01, 1990"
    h.patient_email = "test@example.com"
    h.patient_doctor = "Dr. Nicole Barberis"
    h.patient_type = "NEW_PATIENT"

    # Preferred in DD-MM-YYYY format to match CSV, at HH:MM 24h
    resp = h._sched_check_preferred("28-10-2025 at 08:00")
    assert isinstance(resp, str)
    # Either confirms or offers closest
    assert (
        "is confirmed" in resp
        or "isn’t available" in resp
        or "isn't available" in resp
        or "couldn't find available slots" in resp
    )


def test_classify_patient_prompt_text():
    h = AppointmentBookingHandler(llm_client=None)
    prompt = h.create_system_prompt("CLASSIFY_PATIENT")
    assert "Are you a new patient" in prompt
    assert "returning patient" in prompt


