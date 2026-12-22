"""Offline sandbox entrypoint for predicted-crypto-race-01 on make.fun.

Copies the verified PREDICTED.json bind-by-receipt file from the repository
root into /output/PREDICTED.json with no network access and no secrets.
"""

from pathlib import Path
import shutil
import sys


def copy_bind_receipt(repo_root: Path, output_dir: Path) -> Path:
    """Copy PREDICTED.json to output_dir and return the destination path."""
    src = repo_root / "PREDICTED.json"
    if not src.is_file():
        raise FileNotFoundError(f"Missing bind receipt: {src}")
    output_dir.mkdir(parents=True, exist_ok=True)
    dst = output_dir / "PREDICTED.json"
    shutil.copyfile(src, dst)
    return dst


def main() -> int:
    repo_root = Path(__file__).resolve().parent
    dst = copy_bind_receipt(repo_root, Path("/output"))
    print(f"Copied PREDICTED.json ({dst.stat().st_size} bytes) to {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
