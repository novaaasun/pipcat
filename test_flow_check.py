from bot import AppointmentBookingHandler
from patient_scheduler import PatientScheduler


def main():
    h = AppointmentBookingHandler(llm_client=None)
    h.patient_name = "Edward Cullen"
    h.patient_dob = "July 19, 2000"
    h.patient_email = "edward@example.com"
    h.patient_type = "NEW_PATIENT"
    h.patient_doctor = "Dr. Shikha Gupta"
    h.patient_clinic = "Denver (Central)"

    print("== Earliest Offer ==")
    msg1 = h._offer_earliest_slots()
    print(msg1)

    print("\n== After One Rejection (two more) ==")
    msg2 = h._offer_more_slots()
    print(msg2)

    print("\n== Preferred Time 14:00 ==")
    resp = h.patient_scheduler.find_closest_slots(h.patient_doctor, "2:00 PM", h.patient_type)
    if resp:
        print(f"Closest: {resp[0]['date']} at {resp[0]['start_time']} | Next: {resp[1]['date']} at {resp[1]['start_time']}")
    else:
        print("No close slots found.")


if __name__ == "__main__":
    main()


