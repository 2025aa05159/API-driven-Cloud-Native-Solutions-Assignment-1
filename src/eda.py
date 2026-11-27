import os
import numpy as np
import pandas as pd
from scipy.stats import chi2_contingency
from sklearn.ensemble import RandomForestClassifier
import matplotlib
matplotlib.use("Agg")  # Headless backend for AWS EC2 compatibility
import matplotlib.pyplot as plt
import seaborn as sns
from prefect import task, get_run_logger
from prefect.artifacts import create_markdown_artifact

def cramers_v(x: pd.Series, y: pd.Series) -> float:
    confusion_matrix = pd.crosstab(x, y)
    r, k = confusion_matrix.shape
    if min(k, r) <= 1:
        return 0.0
    chi2 = chi2_contingency(confusion_matrix)[0]
    n = confusion_matrix.sum().sum()
    return float(np.sqrt(chi2 / (n * (min(k, r) - 1))))

@task(name="1.4 Exploratory Data Analysis")
def run_eda(
    df: pd.DataFrame,
    plots_dir: str = "outputs/plots",
    reports_dir: str = "outputs/reports"
) -> dict:
    logger = get_run_logger()
    os.makedirs(plots_dir, exist_ok=True)
    os.makedirs(reports_dir, exist_ok=True)
    df = df.copy()

    # 1. Numeric Correlation (Pearson)
    num_cols = ["tenure", "MonthlyCharges", "TotalCharges"]
    num_corr = df[num_cols].corr()
    logger.info(f"Numeric Correlation Matrix:\n{num_corr.to_string()}")

    # 2. Categorical Correlation with Target (Cramer's V)
    cat_cols = ["Contract", "InternetService", "PaymentMethod", "TechSupport", "OnlineSecurity"]
    cat_corr = {col: round(cramers_v(df[col], df["Churn"]), 4) for col in cat_cols if col in df.columns}
    logger.info(f"Categorical Correlations with Churn (Cramer's V): {cat_corr}")

    # 3. Binning
    df["tenure_bin"] = pd.cut(
        df["tenure_raw"],
        bins=[-1, 12, 24, 48, 72],
        labels=["0-1 Yr", "1-2 Yrs", "2-4 Yrs", "4+ Yrs"]
    )
    logger.info(f"Tenure Binning Counts:\n{df['tenure_bin'].value_counts().to_string()}")

    # 4. Encoding (case/whitespace-safe target mapping)
    df["Churn_Flag"] = df["Churn"].astype(str).str.strip().str.lower().map({"yes": 1, "no": 0})
    feature_df = df.drop(columns=["Churn", "Churn_Flag", "tenure_raw"])
    X_encoded = pd.get_dummies(feature_df, drop_first=True)
    y = df["Churn_Flag"]
    logger.info(f"Encoded Feature Matrix Shape: {X_encoded.shape}")

    # 5. Feature Importance + Backup CSV Export
    rf = RandomForestClassifier(n_estimators=50, max_depth=8, random_state=42, n_jobs=-1)
    rf.fit(X_encoded, y)
    importances = pd.Series(rf.feature_importances_, index=X_encoded.columns).sort_values(ascending=False)
    top_10 = importances.head(10)
    top_10.to_csv(os.path.join(reports_dir, "feature_importance.csv"), header=["importance"])
    logger.info(f"Top 10 Feature Importances:\n{top_10.to_string()}")

    # 6. Visualizations (Univariate & Bivariate)
    plt.figure(figsize=(7, 4))
    sns.histplot(df["MonthlyCharges"], kde=True, bins=30, color="steelblue")
    plt.title("Univariate: Normalized Monthly Charges Distribution")
    plt.savefig(os.path.join(plots_dir, "univariate_monthly_charges.png"), bbox_inches="tight")
    plt.close()

    plt.figure(figsize=(6, 4))
    sns.heatmap(num_corr, annot=True, cmap="coolwarm", fmt=".2f")
    plt.title("Bivariate: Numeric Feature Correlation Heatmap")
    plt.savefig(os.path.join(plots_dir, "bivariate_corr_heatmap.png"), bbox_inches="tight")
    plt.close()

    plt.figure(figsize=(7, 4))
    sns.countplot(data=df, x="Contract", hue="Churn")
    plt.title("Bivariate: Customer Churn by Contract Type")
    plt.savefig(os.path.join(plots_dir, "bivariate_contract_churn.png"), bbox_inches="tight")
    plt.close()

    plt.figure(figsize=(8, 5))
    top_10.sort_values().plot(kind="barh", color="teal")
    plt.title("Top 10 Feature Importances for Customer Churn")
    plt.savefig(os.path.join(plots_dir, "feature_importance.png"), bbox_inches="tight")
    plt.close()

    # 7. Publish Prefect Cloud Markdown Artifact for Dashboard Visibility
    top_features_md = "\n".join([f"| `{feat}` | {score:.4f} |" for feat, score in top_10.head(5).items()])
    cat_corr_md = "\n".join([f"| `{col}` | {val:.4f} |" for col, val in cat_corr.items()])
    markdown_report = f"""# Telco Customer Churn — Automated EDA Summary

### Top 5 Feature Importances
| Feature | Importance |
| :--- | :--- |
{top_features_md}

### Categorical Correlations with Churn (Cramér's V)
| Feature | Cramér's V |
| :--- | :--- |
{cat_corr_md}

- **Encoded Feature Count:** `{X_encoded.shape[1]}`
- **Charts Saved:** `univariate_monthly_charges.png`, `bivariate_corr_heatmap.png`, `bivariate_contract_churn.png`, `feature_importance.png`
- **CSV Export:** `outputs/reports/feature_importance.csv`
"""
    create_markdown_artifact(
        key="telco-eda-summary",
        markdown=markdown_report,
        description="Automated EDA metrics published every 2 minutes"
    )

    logger.info(f"Charts saved to {plots_dir}, CSV saved to {reports_dir}, and Markdown artifact published.")
    return {"top_feature": top_10.index[0], "cramers_v": cat_corr}