import subprocess
from pathlib import Path

DATASET = "hrishitpatel/flight-data-2024"

RAW_DIR = Path("data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

subprocess.run(
    [
        "kaggle",
        "datasets",
        "download",
        "-d", DATASET,
        "-p", str(RAW_DIR),
        "--unzip"
    ],
    check=True
)

print("Dataset downloaded successfully.")