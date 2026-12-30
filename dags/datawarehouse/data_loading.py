import json
import logging
from pathlib import Path


logger = logging.getLogger("airflow.task")

def load_data():
    data_dir = Path("/opt/airflow/data")
    json_files = list(data_dir.glob("YT_data*.json"))
    if not json_files:
        raise FileNotFoundError(f"No JSON files found in {data_dir}")

    file_path = max(json_files, key=lambda path: path.stat().st_mtime)
    logger.info("Loading data from %s", file_path)

    try:
        with file_path.open("r", encoding="utf-8") as file:
            data = json.load(file)
    except json.JSONDecodeError:
        logger.exception("Invalid JSON in %s", file_path)
        raise

    logger.info("Successfully loaded data from %s", file_path)
    return data
