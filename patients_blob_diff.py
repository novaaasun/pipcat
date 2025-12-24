import os
import sys
from typing import List, Tuple, Set

try:
    from dotenv import load_dotenv
except Exception:
    load_dotenv = None

from azure.storage.blob import BlobClient


def load_env(env_path: str = ".env") -> None:
    if load_dotenv is not None:
        try:
            load_dotenv(dotenv_path=env_path)
        except Exception:
            pass


def get_blob_client() -> BlobClient:
    conn = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    container = os.getenv("AZURE_STORAGE_CONTAINER", "voice-data")
    blob_name = os.getenv("AZURE_STORAGE_BLOB", "patients.csv")
    if not conn:
        raise RuntimeError("AZURE_STORAGE_CONNECTION_STRING is not set")
    return BlobClient.from_connection_string(conn, container_name=container, blob_name=blob_name)


def read_local_csv_bytes(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def split_header_and_rows(csv_bytes: bytes) -> Tuple[str, List[str]]:
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if not lines:
        return "", []
    header = lines[0]
    rows = lines[1:]
    return header, rows


def compute_diff(blob_rows: List[str], local_rows: List[str]) -> Tuple[Set[str], Set[str]]:
    blob_set = set(blob_rows)
    local_set = set(local_rows)
    added = local_set - blob_set
    removed = blob_set - local_set
    return added, removed


def main() -> int:
    load_env()

    blob = get_blob_client()
    blob_bytes = blob.download_blob().readall()

    local_path = os.path.join(os.path.dirname(__file__), "patients.csv")
    local_bytes = read_local_csv_bytes(local_path)

    blob_header, blob_rows = split_header_and_rows(blob_bytes)
    local_header, local_rows = split_header_and_rows(local_bytes)

    added, removed = compute_diff(blob_rows, local_rows)

    print("BlobRows:", len(blob_rows))
    print("LocalRows:", len(local_rows))
    print("AddedRows (in local not in blob):", len(added))
    print("RemovedRows (in blob not in local):", len(removed))
    print("NetChange:", len(added) - len(removed))

    # Optional: show a few examples
    if added:
        print("\nSampleAdded:")
        for i, row in enumerate(sorted(list(added))[:5]):
            print(f"  + {row}")
    if removed:
        print("\nSampleRemoved:")
        for i, row in enumerate(sorted(list(removed))[:5]):
            print(f"  - {row}")

    return 0


if __name__ == "__main__":
    sys.exit(main())


