import os
import sys
import shlex
import subprocess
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


def read_blob_bytes(blob: BlobClient) -> bytes:
    return blob.download_blob().readall()


def split_header_rows(csv_bytes: bytes) -> Tuple[str, List[str]]:
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if not lines:
        return "", []
    return lines[0], lines[1:]


def compute_diff(before_rows: List[str], after_rows: List[str]) -> Tuple[Set[str], Set[str]]:
    before_set = set(before_rows)
    after_set = set(after_rows)
    added = after_set - before_set
    removed = before_set - after_set
    return added, removed


def run_command(cmd_args: List[str]) -> int:
    # Inherit stdio so you can interact/see logs
    try:
        proc = subprocess.run(cmd_args, check=False)
        return proc.returncode
    except FileNotFoundError as e:
        print("Command not found:", cmd_args[0])
        return 127


def main() -> int:
    if "--" not in sys.argv:
        print("Usage: python blob_call_diff.py -- <command> [args...]")
        print("Example: python blob_call_diff.py -- .\\sara\\Scripts\\python.exe bot.py")
        return 2

    sep_idx = sys.argv.index("--")
    cmd = sys.argv[sep_idx + 1 :]
    if not cmd:
        print("No command provided after --")
        return 2

    load_env()
    blob = get_blob_client()

    # Capture BEFORE state
    before_props = blob.get_blob_properties()
    before_bytes = read_blob_bytes(blob)
    _, before_rows = split_header_rows(before_bytes)

    print("BEFORE: size=", before_props.size, " last_modified=", before_props.last_modified)

    # Run the target command
    rc = run_command(cmd)
    print("Command exited with:", rc)

    # Capture AFTER state
    after_props = blob.get_blob_properties()
    after_bytes = read_blob_bytes(blob)
    _, after_rows = split_header_rows(after_bytes)

    print("AFTER:  size=", after_props.size, " last_modified=", after_props.last_modified)

    added, removed = compute_diff(before_rows, after_rows)
    print("\nChanges in this call:")
    print("  RowsAdded:", len(added))
    print("  RowsRemoved:", len(removed))
    print("  NetChange:", len(added) - len(removed))

    if added:
        print("\nSample Added (up to 10):")
        for row in list(added)[:10]:
            print("  +", row)
    if removed:
        print("\nSample Removed (up to 10):")
        for row in list(removed)[:10]:
            print("  -", row)

    return rc


if __name__ == "__main__":
    sys.exit(main())


