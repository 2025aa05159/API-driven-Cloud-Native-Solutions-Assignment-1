import os
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import MinMaxScaler
from prefect import task, get_run_logger
@task(name="1.3 Data Preprocessing")
def preprocess_data(
    df: pd.DataFrame,
    output_path: str = "data/processed/cleaned_dataset.csv"
) -> pd.DataFrame:
    logger = get_run_logger()
    df = df.copy()
    if "customerID" in df.columns:
        df.drop(columns=["customerID"], inplace=True)
    # Convert TotalCharges to numeric (exposes 11 blank values as NaN)
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce")
    logger.info(f"Data Types:\n{df.dtypes.to_string()}")
    logger.info(f"Summary Statistics:\n{df.describe().to_string()}")
    logger.info(
        f"Missing Values (Before Imputation):\n"
        f"{df.isnull().sum()[df.isnull().sum() > 0].to_string()}"
    )
    # Impute missing numeric values with median
    num_cols = ["tenure", "MonthlyCharges", "TotalCharges"]
    imputer = SimpleImputer(strategy="median")
    df[num_cols] = imputer.fit_transform(df[num_cols])
    logger.info(
        f"Missing Values (After Imputation): "
        f"{df[num_cols].isnull().sum().to_dict()}"
    )
    # Preserve raw tenure for readable EDA binning, then normalize numeric columns
    df["tenure_raw"] = df["tenure"]
    scaler = MinMaxScaler()
    df[num_cols] = scaler.fit_transform(df[num_cols])
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    logger.info(f"Normalized data saved to {output_path}")
    return df