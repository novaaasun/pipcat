import os
import sys
import io
import datetime as dt
from typing import Tuple

try:
    from dotenv import load_dotenv
except Exception:
    load_dotenv = None

from azure.storage.blob import BlobClient


def load_env(env_path: str = ".env") -> None:
    if load_dotenv is not None:
        # Best-effort: load variables from .env if present
        try:
            load_dotenv(dotenv_path=env_path)
        except Exception:
            pass


def get_blob_client() -> BlobClient:
    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    container_name = os.getenv("AZURE_STORAGE_CONTAINER", "voice-data")
    blob_name = os.getenv("AZURE_STORAGE_BLOB", "patients.csv")

    if not connection_string:
        raise RuntimeError("AZURE_STORAGE_CONNECTION_STRING is not set")

    return BlobClient.from_connection_string(
        connection_string,
        container_name=container_name,
        blob_name=blob_name,
    )


def blob_exists_and_props(blob: BlobClient) -> Tuple[bool, dict]:
    try:
        props = blob.get_blob_properties()
        return True, {
            "size": props.size,
            "etag": props.etag,
            "last_modified": props.last_modified,
            "content_type": props.content_settings.content_type,
            "md5": getattr(props, "content_settings", None)
            and getattr(props.content_settings, "content_md5", None),
        }
    except Exception:
        return False, {}


def download_bytes(blob: BlobClient) -> bytes:
    return blob.download_blob().readall()


def head_preview(csv_bytes: bytes, num_lines: int = 5) -> str:
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    return "\n".join(lines[:num_lines])


def count_rows(csv_bytes: bytes) -> int:
    # Count non-empty lines (header + data)
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    return sum(1 for line in text.splitlines() if line.strip())


def upload_bytes(blob: BlobClient, data: bytes) -> None:
    blob.upload_blob(data, overwrite=True, content_type="text/csv")


def main() -> int:
    load_env()

    # Primary blob (patients.csv)
    blob = get_blob_client()
    exists, props = blob_exists_and_props(blob)

    print("Exists:", exists)
    if not exists:
        print("Blob not found. Check container, blob name, or permissions.")
        return 2

    print("Size:", props.get("size"))
    print("LastModified:", props.get("last_modified"))
    print("ETag:", props.get("etag"))
    print("ContentType:", props.get("content_type"))

    # Download and show a quick preview
    data = download_bytes(blob)
    print("Preview (first 5 lines):")
    print(head_preview(data, num_lines=5))

    # Write test: operate on a temporary copy to avoid modifying production blob
    ts = dt.datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    container = blob.container_name
    temp_name = f"patients_test_copy_{ts}.csv"
    temp_blob = BlobClient.from_connection_string(
        os.environ["AZURE_STORAGE_CONNECTION_STRING"],
        container_name=container,
        blob_name=temp_name,
    )

    print(f"\nCreating temp test blob: {container}/{temp_name}")
    upload_bytes(temp_blob, data)

    before = count_rows(download_bytes(temp_blob))
    print("Temp copy row count (before):", before)

    # Append a dummy row and re-upload to verify write access
    text = data.decode("utf-8-sig", errors="replace")
    newline = "\n" if text.endswith("\n") else "\n"
    dummy_row = "__healthcheck__,__do_not_use__,__delete_ok__"
    updated_text = text + newline + dummy_row
    upload_bytes(temp_blob, updated_text.encode("utf-8"))

    after = count_rows(download_bytes(temp_blob))
    print("Temp copy row count (after):", after)

    write_ok = after == before + 1
    print("WriteVerified:", write_ok)

    # Cleanup temp blob
    try:
        temp_blob.delete_blob()
        print("Temp blob deleted.")
    except Exception as e:
        print("Warning: failed to delete temp blob:", e)

    return 0 if write_ok else 3


if __name__ == "__main__":
    sys.exit(main())


