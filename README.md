# AIMLCZG549 – API-driven Cloud Native Solutions: Assignment I

**Project:** Telco Customer Churn – cloud data pipeline (Prefect) with API access
**Weightage:** 15 marks (group assignment, 2–4 students, 3 weeks, no extension, no makeup)

## 1. Assignment requirements

**Objective:** Create a cloud-based Data Science / ML application that includes (1) a data pipeline (ingestion, preprocessing, EDA, monitoring) and (2) API access to the application's details.

### Sub-Objective 1: Data Pipeline (10 marks)
| # | Activity | Requirement |
|---|---|---|
| 1.1 | Business understanding | Identify a business problem in data science |
| 1.2 | Data ingestion | Find a suitable public dataset (e.g. Kaggle) with enough records for a meaningful experiment |
| 1.3 | Pre-processing | Summary statistics, missing-value check, impute missing numeric data, show data types, normalize |
| 1.4 | EDA | Correlation coefficients, numeric/categorical correlations, binning, encoding, feature importance, univariate and bivariate charts |
| 1.5 | DataOps | Automate 1.3 and 1.4 as workflows, **schedule every 2 minutes**, log all activity, **display on a cloud dashboard** |

### Sub-Objective 2: API Access (5 marks)
| # | Activity | Requirement |
|---|---|---|
| 3.1 | Retrieve key details | Use **built-in APIs** to get application info (flow, deployment, etc.) |
| 3.2 | Display details | Present **at least four** application details retrieved via APIs |
| 3.3 | Testing & documentation | Test with an API client, show successful requests/responses, verify HTTP status codes, document sample request/response with screenshots |

### Submission
- **(a)** Word/PDF report `<groupid>.docx` or `<groupid>.pdf` with project details, explanations, application screenshots, and **each member's contribution highlighted**. Only one member uploads for the group.
- **(b)** Demo video of the entire project, uploaded to Google Drive and shared.

## 2. Our solution and requirement mapping

**Business problem:** a telecom wants to understand and reduce customer churn.
**Dataset:** IBM Telco Customer Churn (7,043 rows × 21 columns), downloaded from a public GitHub CSV.
**Stack:** Python 3.12, Prefect 3 (orchestration, scheduling, dashboard, built-in REST API), pandas, scikit-learn, matplotlib/seaborn.

| Req | Where it is implemented |
|---|---|
| 1.1 | This README; business context in the report |
| 1.2 | `ingest` task in `pipeline.py` |
| 1.3 | `preprocess` task: dtypes, `describe()`, missing counts, median imputation of `TotalCharges`, z-score scaling |
| 1.4 | `eda` task: correlation heatmap, tenure/charge bins, churn-rate spread per categorical, one-hot encoding, RandomForest importance, charts in `output/` |
| 1.5 | `churn_pipeline` flow served with `interval=120`; logs and artifacts in the Prefect dashboard |
| 3.1–3.2 | `api_client.py`: `/health`, `/flows/filter`, `/deployments/filter`, `/flow_runs/filter`, `/logs/filter`, `/admin/version` |
| 3.3 | Same calls repeated in Postman; screenshots show HTTP 200 |

## 3. Run requirements
- **Python 3.12** and [`uv`](https://docs.astral.sh/uv/) (or pip + venv)
- **Python packages** (`requirements.txt`): prefect ≥ 3.0, pandas, numpy, scikit-learn, matplotlib, seaborn, requests
- **Internet access**: the dataset is downloaded on the first run, then cached in `data/`
- **Port 4200 free** for the local Prefect server (if you get "Port 4200 is already in use", find the process with `lsof -nP -iTCP:4200 -sTCP:LISTEN` and stop it, e.g. an old Docker container, or use `prefect server start --port 4201` and set `PREFECT_API_URL` to match)
- **Prefect Cloud account** (free tier) for the cloud-dashboard requirement
- **Postman** (or similar API client) for the API testing screenshots
- Two terminal tabs: one for the server, one for the pipeline

## 4. Setup and run
```bash
uv venv --python 3.12 .venv && uv pip install -r requirements.txt
source .venv/bin/activate
```

**Local dashboard** (http://127.0.0.1:4200):
```bash
prefect server start                       # terminal 1
export PREFECT_API_URL=http://127.0.0.1:4200/api
python pipeline.py                         # terminal 2: runs every 120 s
```

**Prefect Cloud** (required for the cloud-dashboard item):
```bash
prefect cloud login
python pipeline.py
```

One-off run: `python pipeline.py --once`
API calls: `python api_client.py` (for Cloud also set `PREFECT_API_URL` and `PREFECT_API_KEY`).

## 5. Submission checklist
- [x] Pipeline: ingestion, preprocessing, EDA (1.2–1.4)
- [x] 2-minute schedule with logging (verified on local server)
- [x] API client script returning flow, deployment, run, log and version details
- [ ] Run on Prefect Cloud and capture dashboard screenshots (runs, logs, artifacts, schedule)
- [ ] Postman requests/responses with status-code screenshots
- [ ] Report `<groupid>.docx/.pdf` with screenshots, explanations and member contributions
- [ ] Demo video uploaded to Google Drive and shared

## 6. Group members and contributions
| Member | Student ID | Contribution |
|---|---|---|
| _TBD_ | | |
| _TBD_ | | |
