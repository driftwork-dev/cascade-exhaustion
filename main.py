"""Offline sandbox entrypoint for predicted-crypto-race-01 on make.fun.

Copies PREDICTED.json from the repository root to /output/PREDICTED.json with
no network calls and no environment secrets.
"""

from pathlib import Path
import shutil


def main() -> int:
    src = Path(__file__).resolve().parent / "PREDICTED.json"
    out_dir = Path("/output")
    out_dir.mkdir(parents=True, exist_ok=True)
    dst = out_dir / "PREDICTED.json"
    shutil.copyfile(src, dst)
    print(f"Copied {src.name} ({dst.stat().st_size} bytes) to {dst}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
