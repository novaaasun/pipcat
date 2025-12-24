import copy
import csv
import os

from bot import AppointmentBookingHandler
from patient_scheduler import PatientScheduler


def read_calendar_rows(path: str):
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return []
    with open(path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    return rows, reader.fieldnames


def write_calendar_rows(path: str, rows, fieldnames):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for r in rows:
            writer.writerow({k: r.get(k, "") for k in fieldnames})


def main():
    handler = AppointmentBookingHandler(llm_client=None)
    handler.patient_name = "Flow Tester"
    handler.patient_dob = "January 1, 1990"
    handler.patient_email = "flow@test.com"
    handler.patient_type = "NEW_PATIENT"
    handler.patient_doctor = "Dr. Shikha Gupta"
    handler.patient_clinic = "Denver (Central)"

    scheduler = PatientScheduler()
    calendar_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "calenderrr.csv")
    rows, headers = read_calendar_rows(calendar_path)
    original_rows = copy.deepcopy(rows)

    try:
        print("== Start: Earliest two slots ==")
        msg = handler._offer_earliest_slots()
        print(msg)

        print("\n== Rejection -> next two slots ==")
        msg2 = handler._offer_more_slots()
        print(msg2)

        print("\n== Preferred time near 2:00 PM ==")
        closest = scheduler.find_closest_slots(handler.patient_doctor, "2:00 PM", handler.patient_type)
        if not closest:
            print("No close slots found; aborting booking test.")
            return
        pick = closest[0]
        print(f"Picking: {pick['date']} at {pick['start_time']}")

        # Book and verify
        success = scheduler.book_appointment_slot(handler.patient_doctor, pick["date"], pick["start_time"], handler.patient_name)
        if not success:
            print("Booking failed.")
            return

        # Reload and confirm booked
        rows_after, _ = read_calendar_rows(calendar_path)
        found = None
        for r in rows_after[0]:
            pass
        for r in rows_after:
            if (
                r.get("Doctor", "").strip() == handler.patient_doctor
                and r.get("Date", "").strip() == pick["date"]
                and r.get("Start_Time", "").strip() == pick["start_time"]
            ):
                found = r
                break
        if found and found.get("Status", "").lower() == "booked":
            print("\n✅ Booking verified in calendar: status=Booked")
        else:
            print("\n❌ Booking not reflected in calendar")

    finally:
        # Restore calendar to original state
        write_calendar_rows(calendar_path, original_rows, headers)
        print("\n(Restored calenderrr.csv to original state)")


if __name__ == "__main__":
    main()


