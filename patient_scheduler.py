import csv
import os
from datetime import datetime
from typing import List, Optional, Dict, Any
import re
from difflib import get_close_matches, SequenceMatcher

class PatientScheduler:
    """Complete patient data management for appointment scheduling with medical assistant functionality"""
    
    def __init__(self, csv_file: str = "patients.csv"):
        self.csv_file = csv_file
        self.doctors = [
            "Dr. Nicole Barberis",
            "Dr. Shikha Gupta", 
            "Dr. Mark Menich",
            "Dr. William 'Bill' Newman",
            "Dr. Jeffrey Rumbyrt",
            "Dr. Kara Crosby",
            "Dr. Anna K Meyer"
        ]
        self.clinics = [
            "Boulder",
            "Lakewood (West)",
            "Westminster (North)", 
            "Denver (Central)",
            "Littleton (Southwest)",
            "Arvada"
        ]
        
        # Create CSV file if it doesn't exist
        if not os.path.exists(self.csv_file):
            self.create_csv_file()

    def create_csv_file(self):
        """Create CSV file with proper headers matching the appointment booking system"""
        with open(self.csv_file, 'w', newline='', encoding='utf-8') as file:
            writer = csv.writer(file)
            writer.writerow([
                'Name', 'DOB', 'Email', 'Status', 'Appointment_Type', 'Duration', 
                'Doctor', 'Clinic', 'Last_Visit', 'PhoneNumber', 'Insurance_Provider', 'Insurance_ID', 'Slot_Satisfaction', 'Appointment'
            ])

    def normalize_dob(self, dob_input: str) -> str:
        """Normalize date of birth input to standard format 'Month DD YYYY'"""
        try:
            if not dob_input or not dob_input.strip():
                return "Invalid date format"
            
            # Check for malformed dates with multiple months/years separated by spaces (e.g., "February 1986 July 8")
            words = dob_input.strip().split()
            months = {'january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december'}
            month_abbrs = {'jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'}
            
            month_indices = []
            for i, word in enumerate(words):
                if word.lower().strip(',.') in months or word.lower().strip(',.') in month_abbrs:
                    month_indices.append(i)
            
            # If we found multiple months, try to extract the most likely date
            if len(month_indices) >= 2:
                # Try to find a valid date by looking for pattern: Month Day, Year or Month Day Year
                # Extract just the last month and its adjacent values
                last_month_idx = month_indices[-1]
                potential_date_parts = words[max(0, last_month_idx-2):min(len(words), last_month_idx+3)]
                cleaned = ' '.join(potential_date_parts)
            else:
                # Clean the input - remove extra characters but keep date separators and commas
                cleaned = re.sub(r'[^\w\s\/\-\.,]', '', dob_input.strip())
            
            # Try multiple parsing strategies
            date_formats = [
                # Common numeric formats
                '%m/%d/%Y', '%d/%m/%Y', '%Y-%m-%d', '%m-%d-%Y', '%d-%m-%Y',
                '%m.%d.%Y', '%d.%m.%Y', '%Y.%m.%d',
                # Month name formats
                '%B %d %Y', '%b %d %Y', '%d %B %Y', '%d %b %Y',
                '%B %d, %Y', '%b %d, %Y', '%d %B, %Y', '%d %b, %Y',
                # Handle missing space after comma (e.g., "July 22,000")
                '%B %d,%Y', '%b %d,%Y', '%d %B,%Y', '%d %b,%Y',
                # YYYY Month DD format (Emma Johnson case)
                '%Y %B %d', '%Y %b %d',
                # YYYY, Month DD format (with comma after year)
                '%Y, %B %d', '%Y, %b %d',
                # With ordinal suffixes (remove ordinals first)
                '%B %d %Y', '%b %d %Y',  # Will handle after removing ordinals
                # Two-digit years
                '%m/%d/%y', '%d/%m/%y', '%B %d %y', '%b %d %y',
                # Month DD format (no year - assume current year for appointments)
                '%B %d', '%b %d'
            ]
            
            # Remove ordinal suffixes (1st, 2nd, 3rd, 4th, etc.)
            cleaned_no_ordinals = re.sub(r'(\d+)(st|nd|rd|th)', r'\1', cleaned)
            
            for fmt in date_formats:
                for date_str in [cleaned, cleaned_no_ordinals]:
                    try:
                        parsed_date = datetime.strptime(date_str, fmt)
                        
                        # Handle year conversion for different contexts
                        # If year is 1900, it means no year was provided - convert to 2025 for appointments
                        if parsed_date.year == 1900:
                            parsed_date = parsed_date.replace(year=2025)
                        elif parsed_date.year <= 2024:
                            # Check if this looks like a birth year (1901-2024) vs appointment year
                            if parsed_date.year >= 1901 and parsed_date.year <= 2024:
                                # This is likely a birth year, keep it as-is
                                pass
                            else:
                                # This might be an appointment date, convert to 2025
                                parsed_date = parsed_date.replace(year=2025)
                        
                        # Convert to standard format: Month DD, YYYY
                        normalized = parsed_date.strftime('%B %d, %Y')
                        return normalized
                    except ValueError:
                        continue
            
            return "Invalid date format"
            
        except Exception as e:
            return "Invalid date format"

    def validate_doctor(self, doctor_input: str) -> Optional[str]:
        """Validate and return matching doctor name with fuzzy matching"""
        if not doctor_input or not doctor_input.strip():
            return None
            
        doctor_input_clean = doctor_input.lower().strip()
        
        # Remove "Dr." prefix if present for cleaner matching
        if doctor_input_clean.startswith("dr.") or doctor_input_clean.startswith("dr "):
            doctor_input_clean = doctor_input_clean.replace("dr.", "").replace("dr ", "").strip()
        
        # Try exact match first
        for doctor in self.doctors:
            doctor_lower = doctor.lower()
            doctor_name_clean = doctor_lower.replace("dr. ", "").strip()
            
            # Check if input matches doctor name (partial match)
            if (doctor_input_clean in doctor_lower or 
                doctor_input_clean in doctor_name_clean or
                any(word in doctor_lower for word in doctor_input_clean.split() if len(word) > 2)):
                return doctor
        
        # Try fuzzy matching with stricter similarity (85% instead of 80%)
        # Only use fuzzy matching if we have substantial words to match
        words = [w for w in doctor_input_clean.split() if len(w) > 2]
        if words:
            doctor_list_clean = [d.lower().replace("dr. ", "").strip() for d in self.doctors]
            matches = get_close_matches(doctor_input_clean, doctor_list_clean, n=1, cutoff=0.75)
            if matches:
                # Find the original case version
                for doctor in self.doctors:
                    doctor_clean = doctor.lower().replace("dr. ", "").strip()
                    if doctor_clean == matches[0]:
                        # For single-word inputs that might be compound (e.g., "shivagupta" -> "shikha gupta")
                        # Check if the input is similar enough to the matched doctor name
                        if len(words) == 1 and len(doctor_clean.split()) > 1:
                            # Single word input matching multi-word name - check if parts of the word match
                            input_word = words[0]
                            doctor_words = doctor_clean.split()
                            # Check if any part of the input word matches any doctor word
                            # or if the fuzzy match was good enough (already passed 75% threshold)
                            if any(part in input_word or input_word in part for part in doctor_words if len(part) > 3):
                                return doctor
                            # If fuzzy match is very high (>= 85%), trust it even without word matches
                            similarity = SequenceMatcher(None, doctor_input_clean, doctor_clean).ratio()
                            if similarity >= 0.85:
                                return doctor
                        else:
                            # Multi-word input - check if key words match
                            all_words_match = True
                            for word in words:
                                if word not in doctor_clean:
                                    all_words_match = False
                                    break
                            if all_words_match:
                                return doctor
                            # If fuzzy match is very high (>= 85%), trust it even if some words don't match
                            similarity = SequenceMatcher(None, doctor_input_clean, doctor_clean).ratio()
                            if similarity >= 0.85:
                                return doctor
        
        return None

    def validate_clinic(self, clinic_input: str) -> Optional[str]:
        """Validate and return matching clinic name with fuzzy matching"""
        if not clinic_input or not clinic_input.strip():
            return None
            
        clinic_input_clean = clinic_input.lower().strip()
        # Alias normalization (Centre vs Central, punctuation variants)
        alias_map = {
            "denver centre": "Denver (Central)",
            "denver center": "Denver (Central)",
            "denver central": "Denver (Central)",
            "lakewood": "Lakewood (West)",
            "westminster": "Westminster (North)",
            "littleton": "Littleton (Southwest)",
        }
        for k, v in alias_map.items():
            if k in clinic_input_clean:
                return v
        
        # Try exact match first
        for clinic in self.clinics:
            clinic_lower = clinic.lower()
            # Check if input matches clinic name (partial match)
            if (clinic_input_clean in clinic_lower or 
                any(word in clinic_lower for word in clinic_input_clean.split() if len(word) > 2)):
                return clinic
        
        # Try fuzzy matching with stricter similarity (85% instead of 80%)
        # Only use fuzzy matching if we have substantial words to match
        words = [w for w in clinic_input_clean.split() if len(w) > 2]
        if words:
            matches = get_close_matches(clinic_input_clean, [c.lower() for c in self.clinics], n=1, cutoff=0.85)
            if matches:
                # Find the original case version
                for clinic in self.clinics:
                    if clinic.lower() == matches[0]:
                        # Additional validation: check if key words match
                        for word in words:
                            if word not in clinic.lower():
                                return None  # If key words don't match, reject
                        return clinic
        
        return None

    def get_doctors_list(self) -> List[str]:
        """Get list of available doctors"""
        return self.doctors.copy()

    def get_clinics_list(self) -> List[str]:
        """Get list of available clinics"""
        return self.clinics.copy()

    def search_patient_by_name_dob(self, name: str, dob: str) -> Optional[Dict[str, str]]:
        """Search for existing patient record by name and DOB"""
        try:
            if not os.path.exists(self.csv_file):
                return None
                
            # Normalize search criteria
            normalized_name = name.strip().lower()
            normalized_dob = dob.strip()
            
            with open(self.csv_file, 'r', newline='', encoding='utf-8') as file:
                reader = csv.DictReader(file)
                for row in reader:
                    # Handle both old and new column names
                    patient_name = (row.get('Name') or row.get('name', '')).strip().lower()
                    patient_dob = (row.get('DOB') or row.get('dob', '')).strip()
                    
                    # Check if names and DOB match
                    if patient_name == normalized_name and patient_dob == normalized_dob:
                        return row
            
            return None
            
        except Exception as e:
            print(f"Error searching patient record: {e}")
            return None

    def upsert_patient_row(self, name: str, dob: str, doctor: str, 
                          clinic: str, phone_number: str, email: str = "", 
                          status: str = "", appointment_type: str = "", 
                          duration: str = "", insurance_provider: str = "", 
                          insurance_id: str = "", slot_satisfaction: str = "", 
                          appointment: str = "") -> Dict[str, Any]:
        """Create new patient row for each call. Each call gets a new row with complete data."""
        try:
            current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

            # Ensure file exists with headers
            if not os.path.exists(self.csv_file):
                self.create_csv_file()

            fieldnames = ['Name', 'DOB', 'Email', 'Status', 'Appointment_Type', 'Duration', 
                         'Doctor', 'Clinic', 'Last_Visit', 'PhoneNumber', 'Insurance_Provider', 'Insurance_ID', 'Slot_Satisfaction', 'Appointment']

            # Create new patient data with current values
            patient_data = {
                'Name': name,
                'DOB': dob,
                'Email': email,
                'Status': status,
                'Appointment_Type': appointment_type,
                'Duration': duration,
                'Doctor': doctor,
                'Clinic': clinic,
                'Last_Visit': current_time,
                'PhoneNumber': phone_number,
                'Insurance_Provider': insurance_provider,
                'Insurance_ID': insurance_id,
                'Slot_Satisfaction': slot_satisfaction,
                'Appointment': appointment
            }

            # Check if file is empty (needs header)
            file_needs_header = not os.path.exists(self.csv_file) or os.path.getsize(self.csv_file) == 0

            # Always append a new row for each call
            with open(self.csv_file, 'a', newline='', encoding='utf-8') as file:
                writer = csv.DictWriter(file, fieldnames=fieldnames)
                
                # Only write header if file is empty/new
                if file_needs_header:
                    writer.writeheader()
                
                # Write the new patient row with all current data
                row = {field: patient_data.get(field, '') for field in fieldnames}
                writer.writerow(row)

            print(f"Created new patient entry for call: {name}")
            return patient_data

        except Exception as e:
            print(f"Error upserting patient data: {e}")
            import traceback
            print(f"Traceback: {traceback.format_exc()}")
            return {}

    def get_all_patients(self) -> List[Dict[str, str]]:
        """Get all patient records from CSV"""
        try:
            patients = []
            if os.path.exists(self.csv_file):
                with open(self.csv_file, 'r', newline='', encoding='utf-8') as file:
                    reader = csv.DictReader(file)
                    for row in reader:
                        if row.get('Name', '').strip():  # Skip empty rows
                            patients.append(row)
            return patients
        except Exception as e:
            print(f"Error reading patients: {e}")
            return []

    def classify_patient_type(self, name: str, dob: str) -> tuple[str, str, int]:
        """
        Classify patient as new or returning based on existing records
        Returns: (patient_type, appointment_type, duration_minutes)
        """
        existing_patient = self.search_patient_by_name_dob(name, dob)
        
        if existing_patient:
            return ("RETURNING", "FOLLOW_UP", 30)
        else:
            return ("NEW_PATIENT", "NEW", 60)

    # ===== Calendar-backed scheduling helpers =====
    def _calendar_path(self) -> str:
        """Return absolute path to Calendar_Nov_Dec_2025.csv sitting next to this file."""
        base_dir = os.path.dirname(os.path.abspath(__file__))
        return os.path.join(base_dir, "Calendar_Nov_Dec_2025.csv")

    def _read_calendar_rows(self) -> List[Dict[str, str]]:
        """Read Calendar_Nov_Dec_2025.csv into a list of dict rows (empty list if missing)."""
        path = self._calendar_path()
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            return []
        with open(path, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            return list(reader)

    def _write_calendar_rows(self, rows: List[Dict[str, str]]) -> None:
        """Write rows back to Calendar_Nov_Dec_2025.csv preserving header order."""
        path = self._calendar_path()
        if not rows:
            return
        fieldnames = list(rows[0].keys())
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for r in rows:
                writer.writerow({k: r.get(k, "") for k in fieldnames})

    def _parse_datetime(self, date_str: str, time_str: str) -> Optional[datetime]:
        """Parse DD-MM-YYYY and HH:MM into a datetime; returns None on failure."""
        try:
            return datetime.strptime(f"{date_str} {time_str}", "%d-%m-%Y %H:%M")
        except Exception:
            # Try with possible AM/PM input already normalized in CSV (rare)
            try:
                return datetime.strptime(f"{date_str} {time_str}", "%d-%m-%Y %I:%M %p")
            except Exception:
                return None

    def get_available_slots(self, doctor_name: str, patient_type: str) -> List[Dict[str, str]]:
        """
        Return earliest-first available slots for a doctor.
        - NEW_PATIENT: Prefer native 60-min slots if present; otherwise synthesize from two consecutive 30-min 'Follow-up' slots.
        - RETURNING/others: 30-min 'Follow-up' slots.
        """
        rows = self._read_calendar_rows()
        if not rows:
            return []

        # Base available 30-min follow-up slots for the doctor
        followup_slots: List[Dict[str, str]] = []
        sixty_min_slots: List[Dict[str, str]] = []
        for r in rows:
            if (r.get("Doctor", "").strip() == doctor_name and
                r.get("Status", "").strip().lower() == "available"):
                r_type = r.get("Patient_Type", "").strip()
                duration = (r.get("Duration_Minutes") or r.get("Duration") or "").strip()
                # Normalize output row
                slot = {
                    "date": r.get("Date", "").strip(),
                    "day": r.get("Day", "").strip(),
                    "doctor": r.get("Doctor", "").strip(),
                    "start_time": r.get("Start_Time", "").strip(),
                    "end_time": r.get("End_Time", "").strip(),
                    "status": r.get("Status", "").strip(),
                    "patient_type": r_type,
                    "duration_minutes": duration,
                }
                # Native 60-min slot
                if r_type == "New Patient" or duration in ("60", "60.0"):
                    sixty_min_slots.append(slot)
                # 30-min follow-up
                if r_type == "Follow-up" or duration in ("30", "30.0"):
                    followup_slots.append(slot)

        result: List[Dict[str, str]] = []
        if patient_type == "NEW_PATIENT":
            # Prefer native 60-min first
            result.extend(sixty_min_slots)
            # Then synthesize 60-min by pairing consecutive 30-min follow-ups
            # Group by date, then scan by time
            from collections import defaultdict
            slots_by_date = defaultdict(list)
            for s in followup_slots:
                slots_by_date[s["date"]].append(s)
            for d, lst in slots_by_date.items():
                lst.sort(key=lambda s: self._parse_datetime(s.get("date", ""), s.get("start_time", "")) or datetime.max)
                for i in range(len(lst) - 1):
                    a = lst[i]
                    b = lst[i + 1]
                    a_end = self._parse_datetime(a["date"], a["end_time"]) or datetime.max
                    b_start = self._parse_datetime(b["date"], b["start_time"]) or datetime.min
                    # Check back-to-back
                    if a_end == b_start:
                        synthesized = {
                            "date": a["date"],
                            "day": a.get("day", ""),
                            "doctor": a["doctor"],
                            "start_time": a["start_time"],
                            "end_time": b["end_time"],
                            "status": "Available",
                            "patient_type": "New Patient",
                            "duration_minutes": "60",
                            "_pair_of": [
                                {"date": a["date"], "start_time": a["start_time"]},
                                {"date": b["date"], "start_time": b["start_time"]},
                            ],
                        }
                        result.append(synthesized)
        else:
            # Returning: only 30-min follow-ups
            result.extend(followup_slots)

        # Sort by actual datetime
        def sort_key(s: Dict[str, str]):
            dt = self._parse_datetime(s.get("date", ""), s.get("start_time", ""))
            # Place unparsable at the end
            return dt or datetime.max

        result.sort(key=sort_key)
        return result

    def book_appointment_slot(self, doctor_name: str, date: str, start_time: str, patient_name: str) -> bool:
        """Mark a slot as Booked. If a native 60-min exists, book it; otherwise, for new-patient 60-min,
        book two consecutive 30-min blocks starting at start_time if both are available."""
        rows = self._read_calendar_rows()
        if not rows:
            return False

        updated = False
        matched_row_idx = None
        for r in rows:
            if (r.get("Doctor", "").strip() == doctor_name and
                r.get("Date", "").strip() == date and
                r.get("Start_Time", "").strip() == start_time and
                r.get("Status", "").strip().lower() == "available"):
                matched_row_idx = rows.index(r)
                # If it's a 60-min row or New Patient row, book it directly
                duration = (r.get("Duration_Minutes") or r.get("Duration") or "").strip()
                if r.get("Patient_Type", "").strip() == "New Patient" or duration in ("60", "60.0"):
                    r["Status"] = "Booked"
                    r["Booked_By"] = patient_name
                    updated = True
                else:
                    # Try to book two 30-min back-to-back blocks (this and the immediate next)
                    # Find next block on same date/doctor where this row's End_Time == next Start_Time
                    this_end = r.get("End_Time", "").strip()
                    pair_row = None
                    for r2 in rows:
                        if (r2.get("Doctor", "").strip() == doctor_name and
                            r2.get("Date", "").strip() == date and
                            r2.get("Start_Time", "").strip() == this_end and
                            r2.get("Status", "").strip().lower() == "available"):
                            pair_row = r2
                            break
                    if pair_row:
                        r["Status"] = "Booked"
                        r["Booked_By"] = patient_name
                        pair_row["Status"] = "Booked"
                        pair_row["Booked_By"] = patient_name
                        updated = True
                break

        if updated:
            # If headers missing Booked_By in first row, add the column to all rows
            headers = set(rows[0].keys())
            if "Booked_By" not in headers:
                for r in rows:
                    if "Booked_By" not in r:
                        r["Booked_By"] = r.get("Booked_By", "")
            self._write_calendar_rows(rows)
        return updated

    def find_closest_slots(self, doctor_name: str, preferred_time_text: str, patient_type: str) -> List[Dict[str, str]]:
        """
        Suggest the closest available slots to a preferred time; respects a specified date if present.
        Returns a list of slots sorted by (date distance if date provided, then absolute time distance).
        """
        # Try to extract a date (supports "October 28, 2025", "28 October 2025", "28-10-2025")
        preferred_date_dmy: Optional[str] = None
        try:
            txt = preferred_time_text or ""
            # remove ordinals
            txt = re.sub(r"(\d+)(st|nd|rd|th)", r"\1", txt, flags=re.IGNORECASE)
            month_names = r"Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?"
            m = re.search(rf"\b(({month_names})\s+\d{{1,2}},\s*\d{{4}})\b", txt, re.IGNORECASE)
            if m:
                token = m.group(1)
                for fmt in ("%B %d, %Y", "%b %d, %Y"):
                    try:
                        preferred_date_dmy = datetime.strptime(token, fmt).strftime("%d-%m-%Y")
                        break
                    except Exception:
                        pass
            if not preferred_date_dmy:
                m2 = re.search(rf"\b(\d{{1,2}})\s+({month_names})\s*,?\s*(\d{{4}})\b", txt, re.IGNORECASE)
                if m2:
                    token = f"{m2.group(1)} {m2.group(2)} {m2.group(3)}"
                    for fmt in ("%d %B %Y", "%d %b %Y"):
                        try:
                            preferred_date_dmy = datetime.strptime(token, fmt).strftime("%d-%m-%Y")
                            break
                        except Exception:
                            pass
            if not preferred_date_dmy:
                n = re.search(r"(\d{2}[-/]\d{2}[-/]\d{4})", txt)
                if n:
                    preferred_date_dmy = n.group(1).replace("/", "-")
        except Exception:
            preferred_date_dmy = None
        # Extract time (optionally with AM/PM)
        time_match = re.search(r"\b(\d{1,2}):(\d{2})\s*(AM|PM|am|pm)?\b", preferred_time_text)
        if not time_match:
            # Also allow inputs like "2pm" or "2 PM"
            time_match = re.search(r"\b(\d{1,2})\s*(AM|PM|am|pm)\b", preferred_time_text)

        if not time_match:
            return []

        if len(time_match.groups()) >= 3 and time_match.group(2):
            # Format like HH:MM AM/PM
            hour = int(time_match.group(1))
            minute = int(time_match.group(2))
            ampm = (time_match.group(3) or "").upper()
        else:
            # Format like H AM/PM
            hour = int(time_match.group(1))
            minute = 0
            ampm = (time_match.group(2) or "").upper() if len(time_match.groups()) >= 2 else ""

        # Normalize to 24h HH:MM
        if ampm in ("AM", "PM"):
            hh = hour % 12
            if ampm == "PM":
                hh += 12
        else:
            hh = hour
        preferred_hhmm = f"{hh:02d}:{minute:02d}"

        # Collect available, compute absolute delta in minutes from preferred time within their days
        slots = self.get_available_slots(doctor_name, patient_type)
        # If a date was specified, prefer slots on that date; if none, fall back to all
        if preferred_date_dmy:
            slots_on_date = [s for s in slots if s.get("date") == preferred_date_dmy]
        else:
            slots_on_date = slots

        def rank(slot: Dict[str, str]) -> tuple:
            # rank by (date distance days, then absolute minutes from preferred time)
            try:
                sdt = self._parse_datetime(slot.get("date", ""), slot.get("start_time", ""))
                date_dist = 0
                if preferred_date_dmy:
                    pdt = datetime.strptime(preferred_date_dmy, "%d-%m-%Y")
                    date_dist = abs((sdt.date() - pdt.date()).days)
                t1 = datetime.strptime(slot.get("start_time", ""), "%H:%M")
                t2 = datetime.strptime(preferred_hhmm, "%H:%M")
                minute_delta = abs(int((t1 - t2).total_seconds() // 60))
                return (date_dist, minute_delta, sdt or datetime.max)
            except Exception:
                return (10**6, 10**9, datetime.max)

        candidates = slots_on_date if slots_on_date else slots
        candidates.sort(key=rank)
        return candidates[:2]