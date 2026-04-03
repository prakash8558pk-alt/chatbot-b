import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SYNC_SCRIPT = ROOT / "scripts" / "sync_schema.py"


if __name__ == "__main__":
    raise SystemExit(subprocess.call([sys.executable, str(SYNC_SCRIPT), "--target", "turso"]))
