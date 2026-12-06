"""Telco Customer Churn - Data pipeline orchestrated with Prefect.

Stages: ingest -> preprocess -> EDA -> report. Scheduled every 2 minutes.
Run once:   python pipeline.py --once
Serve:      python pipeline.py            (deployment, runs every 120 s)
"""
import sys
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import requests
import seaborn as sns
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler

DATA_URL = ("https://raw.githubusercontent.com/IBM/telco-customer-churn-on-icp4d/"
            "master/data/Telco-Customer-Churn.csv")
BASE = Path(__file__).parent
RAW = BASE / "data" / "telco_raw.csv"
OUT = BASE / "output"


@task(retries=2, retry_delay_seconds=5)
def ingest() -> pd.DataFrame:
    log = get_run_logger()
    RAW.parent.mkdir(exist_ok=True)
    if not RAW.exists():
        log.info("Downloading dataset from %s", DATA_URL)
        r = requests.get(DATA_URL, timeout=30)
        r.raise_for_status()
        RAW.write_bytes(r.content)
    df = pd.read_csv(RAW)
    log.info("Ingested %d rows x %d columns", *df.shape)
    return df


@task
def preprocess(df: pd.DataFrame) -> pd.DataFrame:
    log = get_run_logger()
    df = df.copy()
    # TotalCharges has blank strings -> numeric with NaN
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce")
    df["SeniorCitizen"] = df["SeniorCitizen"].astype(int)

    log.info("Data types:\n%s", df.dtypes.to_string())
    log.info("Summary statistics:\n%s", df.describe().round(2).to_string())
    missing = df.isna().sum()
    log.info("Missing values before imputation:\n%s",
             missing[missing > 0].to_string() or "none")

    num_cols = df.select_dtypes(include="number").columns.drop("SeniorCitizen")
    for c in num_cols:
        if df[c].isna().any():
            med = df[c].median()
            df[c] = df[c].fillna(med)
            log.info("Imputed %s with median %.2f", c, med)
    log.info("Missing values after imputation: %d", int(df.isna().sum().sum()))

    scaled = StandardScaler().fit_transform(df[num_cols])
    for i, c in enumerate(num_cols):
        df[f"{c}_scaled"] = scaled[:, i]
    log.info("Normalized (z-score) columns: %s", list(num_cols))

    stats = df.describe().round(2).reset_index().rename(columns={"index": "stat"})
    create_table_artifact(key="summary-statistics", table=stats.to_dict("records"),
                          description="Summary statistics after preprocessing")
    return df


@task
def eda(df: pd.DataFrame) -> dict:
    log = get_run_logger()
    OUT.mkdir(exist_ok=True)
    df = df.copy()
    df["ChurnFlag"] = (df["Churn"] == "Yes").astype(int)

    # Correlation of numeric features
    num = ["tenure", "MonthlyCharges", "TotalCharges", "SeniorCitizen", "ChurnFlag"]
    corr = df[num].corr()
    log.info("Correlation matrix:\n%s", corr.round(3).to_string())
    plt.figure(figsize=(6, 5))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap="coolwarm")
    plt.title("Correlation heatmap")
    plt.tight_layout(); plt.savefig(OUT / "correlation_heatmap.png"); plt.close()

    # Binning
    df["tenure_bin"] = pd.cut(df["tenure"], [-1, 12, 24, 48, 72],
                              labels=["0-12", "13-24", "25-48", "49-72"])
    df["charges_bin"] = pd.qcut(df["MonthlyCharges"], 4,
                                labels=["Low", "Mid", "High", "Premium"])
    churn_by_tenure = df.groupby("tenure_bin", observed=True)["ChurnFlag"].mean().round(3)
    log.info("Churn rate by tenure bin:\n%s", churn_by_tenure.to_string())

    # Categorical association: spread of churn rate across categories
    cats = [c for c in df.select_dtypes(exclude="number").columns
            if c not in ("customerID", "Churn", "tenure_bin", "charges_bin")]
    assoc = {}
    for c in cats:
        m = df.groupby(c)["ChurnFlag"].mean()
        assoc[c] = round(float(m.max() - m.min()), 3)
    log.info("Churn-rate spread by categorical feature: %s",
             dict(sorted(assoc.items(), key=lambda x: -x[1])))

    # Univariate plots
    fig, ax = plt.subplots(1, 3, figsize=(14, 4))
    for a, c in zip(ax, ["tenure", "MonthlyCharges", "TotalCharges"]):
        sns.histplot(df[c], kde=True, ax=a); a.set_title(f"Distribution of {c}")
    plt.tight_layout(); plt.savefig(OUT / "univariate_numeric.png"); plt.close()

    # Bivariate plots
    fig, ax = plt.subplots(1, 3, figsize=(15, 4))
    sns.boxplot(data=df, x="Churn", y="MonthlyCharges", ax=ax[0])
    sns.countplot(data=df, x="Contract", hue="Churn", ax=ax[1])
    sns.barplot(x=churn_by_tenure.index.astype(str), y=churn_by_tenure.values, ax=ax[2])
    ax[2].set_title("Churn rate by tenure bin")
    plt.tight_layout(); plt.savefig(OUT / "bivariate.png"); plt.close()

    # Encoding + feature importance
    feat = df.drop(columns=["customerID", "Churn", "ChurnFlag", "tenure_bin", "charges_bin"])
    feat = feat[[c for c in feat.columns if not c.endswith("_scaled")]]
    X = pd.get_dummies(feat, drop_first=True)
    y = df["ChurnFlag"]
    rf = RandomForestClassifier(n_estimators=100, random_state=42, n_jobs=-1).fit(X, y)
    imp = pd.Series(rf.feature_importances_, index=X.columns).sort_values(ascending=False)
    log.info("Top 10 feature importances:\n%s", imp.head(10).round(4).to_string())
    plt.figure(figsize=(7, 5))
    imp.head(10)[::-1].plot.barh()
    plt.title("Top 10 feature importances (RandomForest)")
    plt.tight_layout(); plt.savefig(OUT / "feature_importance.png"); plt.close()

    create_table_artifact(key="feature-importance",
                          table=[{"feature": k, "importance": round(float(v), 4)}
                                 for k, v in imp.head(10).items()],
                          description="Top 10 features driving churn")
    return {"churn_rate": float(df["ChurnFlag"].mean()),
            "top_features": list(imp.head(5).index),
            "encoded_features": int(X.shape[1])}


@task
def report(df: pd.DataFrame, results: dict):
    log = get_run_logger()
    md = f"""# Churn pipeline run {datetime.now():%Y-%m-%d %H:%M:%S}
- Rows: **{len(df)}**, columns: **{df.shape[1]}**
- Overall churn rate: **{results['churn_rate']:.1%}**
- One-hot encoded feature count: **{results['encoded_features']}**
- Top features: {', '.join(results['top_features'])}
"""
    create_markdown_artifact(key="run-report", markdown=md, description="Run summary")
    log.info("Report published")


@flow(name="telco-churn-pipeline", log_prints=True)
def churn_pipeline():
    df = ingest()
    clean = preprocess(df)
    results = eda(clean)
    report(clean, results)
    print("Pipeline complete")


if __name__ == "__main__":
    if "--once" in sys.argv:
        churn_pipeline()
    else:
        churn_pipeline.serve(name="churn-every-2-min", interval=120)
