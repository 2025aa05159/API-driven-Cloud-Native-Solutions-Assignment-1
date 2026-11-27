import os
import pandas as pd
from prefect import task, get_run_logger
@task(name="1.2 Data Ingestion", retries=2, retry_delay_seconds=10)
def ingest_data(filepath: str) -> pd.DataFrame:
    logger = get_run_logger()
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Dataset not found at path: {filepath}")
    df = pd.read_csv(filepath)
    logger.info(f"Ingested dataset from {filepath}")
    logger.info(f"Dataset Shape: {df.shape[0]} rows, {df.shape[1]} columns")
    return df