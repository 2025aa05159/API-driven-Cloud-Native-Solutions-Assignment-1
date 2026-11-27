from pathlib import Path
from prefect import flow, get_run_logger
from src.ingestion import ingest_data
from src.preprocessing import preprocess_data
from src.eda import run_eda

BASE_DIR = Path(__file__).resolve().parent.parent

@flow(name="telco-churn-dataops-pipeline", log_prints=True)
def main_pipeline(filepath: str = "data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv"):
    logger = get_run_logger()
    logger.info("Starting Telco Customer Churn DataOps Pipeline...")

    resolved_input = str((BASE_DIR / filepath).resolve()) if not Path(filepath).is_absolute() else filepath
    processed_output = str((BASE_DIR / "data/processed/cleaned_dataset.csv").resolve())
    plots_dir = str((BASE_DIR / "outputs/plots").resolve())
    reports_dir = str((BASE_DIR / "outputs/reports").resolve())

    raw_df = ingest_data(resolved_input)
    clean_df = preprocess_data(raw_df, output_path=processed_output)
    eda_results = run_eda(clean_df, plots_dir=plots_dir, reports_dir=reports_dir)

    logger.info(f"Pipeline Completed Successfully. Top Driver: {eda_results['top_feature']}")

if __name__ == "__main__":
    main_pipeline()