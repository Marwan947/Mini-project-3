"""Download and extract the MovieLens 1M dataset."""
import io
import sys
import zipfile
from pathlib import Path

import requests

URL = "https://files.grouplens.org/datasets/movielens/ml-1m.zip"
DATA_DIR = Path(__file__).resolve().parents[1] / "data"
TARGET_DIR = DATA_DIR / "ml-1m"


def main() -> int:
    if (TARGET_DIR / "ratings.dat").exists():
        print(f"Dataset already present at {TARGET_DIR}")
        return 0

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Downloading {URL} ...")
    response = requests.get(URL, stream=True, timeout=120)
    response.raise_for_status()
    payload = io.BytesIO(response.content)

    print(f"Extracting to {DATA_DIR} ...")
    with zipfile.ZipFile(payload) as zf:
        zf.extractall(DATA_DIR)

    if not (TARGET_DIR / "ratings.dat").exists():
        print("ERROR: ratings.dat not found after extraction", file=sys.stderr)
        return 1

    print(f"Done. ratings.dat at {TARGET_DIR / 'ratings.dat'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
