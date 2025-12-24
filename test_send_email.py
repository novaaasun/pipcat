import os
import csv
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

try:
    from dotenv import load_dotenv
except Exception:
    load_dotenv = None


def load_env(env_path: str = ".env") -> None:
    if load_dotenv is not None:
        try:
            load_dotenv(dotenv_path=env_path)
        except Exception:
            pass


def get_last_email(csv_path: str) -> str:
    last_email = None
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        # Expect header in row 0; email appears in column index 2 in your file
        for i, row in enumerate(reader):
            if not row:
                continue
            # Skip header if it contains known header names
            if i == 0 and any(h.lower() in (row[0] or '').lower() for h in ["name", "full name", "patient"]):
                continue
            if len(row) >= 3:
                email = (row[2] or "").strip()
                if email and "@" in email:
                    last_email = email
    if not last_email:
        raise RuntimeError("Could not find any valid email in patients.csv")
    return last_email


def send_test_email(to_email: str) -> None:
    smtp_email = os.environ.get("SMTP_EMAIL")
    smtp_password = os.environ.get("SMTP_PASSWORD")
    smtp_server = os.environ.get("SMTP_SERVER", "smtp.gmail.com")
    smtp_port = int(os.environ.get("SMTP_PORT", "587"))

    if not smtp_email or not smtp_password:
        raise RuntimeError("SMTP_EMAIL/SMTP_PASSWORD not set in environment")

    subject = "Maya Bot - Test Email"
    text_body = "This is a test email from the Maya bot SMTP configuration."

    msg = MIMEMultipart('alternative')
    msg['From'] = smtp_email
    msg['To'] = to_email
    msg['Subject'] = subject
    msg.attach(MIMEText(text_body, 'plain'))

    with smtplib.SMTP(smtp_server, smtp_port) as server:
        server.starttls()
        server.login(smtp_email, smtp_password)
        server.send_message(msg)


def main() -> None:
    load_env()
    csv_path = os.path.join(os.path.dirname(__file__), "patients.csv")
    to_email = get_last_email(csv_path)
    print("Sending test email to:", to_email)
    send_test_email(to_email)
    print("OK - test email sent")


if __name__ == "__main__":
    main()


