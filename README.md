# AIMLCZG549 – API-driven Cloud Native Solutions: Assignment I (Group 11)

**Project:** Telco Customer Churn – cloud data pipeline (Prefect) with built-in REST API access
**Weightage:** 15 marks (group assignment, 3 weeks)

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
- **(a)** Word/PDF report `<groupid>.docx` with project details, screenshots, explanations and each member's contribution (`Group11.docx`). One member uploads for the group.
- **(b)** Demo video of the entire project, uploaded to Google Drive and shared.

## 2. Our solution and requirement mapping

**Business problem:** a telecom wants to understand and reduce customer churn.
**Dataset:** IBM Telco Customer Churn (7,043 rows × 21 columns), downloaded from a public GitHub CSV.
**Stack:** Python 3.12, Prefect 3 + Prefect Cloud (orchestration, scheduling, dashboard, built-in REST API), pandas, scikit-learn, matplotlib/seaborn, Postman.

| Req | Where it is implemented |
|---|---|
| 1.1 | This README and section 2.1 of the report |
| 1.2 | `ingest` task in `pipeline.py` |
| 1.3 | `preprocess` task: dtypes, `describe()`, missing counts, median imputation of `TotalCharges`, z-score scaling |
| 1.4 | `eda` task: correlation heatmap, tenure/charge bins, churn-rate spread per categorical, one-hot encoding, RandomForest importance, charts in `output/` |
| 1.5 | `churn_pipeline` flow deployed as `churn-every-2-min` with `interval=120`; logs and artifacts on the Prefect Cloud dashboard |
| 3.1–3.2 | Prefect REST API calls in `Prefect API.postman_collection.json` and `api_client.py` |
| 3.3 | 10 Postman requests with automated tests; screenshots in `images/` (files `12_…` to `21_…`) |

### Postman collection (10 requests)
| # | Method | Endpoint | Expected |
|---|---|---|---|
| 1 | GET | `/health` | 200 |
| 2 | POST | `/flows/filter` | 200 |
| 3 | GET | `/flows/{flow_id}` | 200 |
| 4 | POST | `/deployments/filter` | 200 |
| 5 | GET | `/deployments/{deployment_id}` | 200 |
| 6 | POST | `/flow_runs/filter` | 200 |
| 7 | GET | `/flow_runs/{flow_run_id}` | 200 |
| 8 | POST | `/logs/filter` | 200 |
| 9 | POST | `/artifacts/filter` | 200 |
| 10 | GET | `/flows/{unknown id}` | 404 (error case) |

The base URL is `https://api.prefect.cloud/api/accounts/{account_id}/workspaces/{workspace_id}`.
Authentication is a Bearer token (Prefect API key). **The key is not in this repository**: set it in the collection's Authorization tab or as a Postman Vault secret named `prefect-api-key`.
Set the `flow_id`, `deployment_id` and `flow_run_id` collection variables to values from your own workspace (use requests 2, 4 and 6 to find them).

## 3. Run requirements
- **Python 3.12** and [`uv`](https://docs.astral.sh/uv/) (or pip + venv)
- **Python packages** (`requirements.txt`): prefect ≥ 3.0, pandas, numpy, scikit-learn, matplotlib, seaborn, requests
- **Internet access**: the dataset is downloaded on the first run, then cached in `data/`
- **Prefect Cloud account** (free tier) for the cloud-dashboard requirement
- **Postman** (or similar API client) for the API testing
- **Port 4200 free** only if you use the local Prefect server (if it is in use, find the process with `lsof -nP -iTCP:4200 -sTCP:LISTEN` and stop it, or use `prefect server start --port 4201` and set `PREFECT_API_URL` to match)

## 4. Setup and run
```bash
uv venv --python 3.12 .venv && uv pip install -r requirements.txt
source .venv/bin/activate
```

**Prefect Cloud** (used for the submission):
```bash
prefect cloud login
python pipeline.py        # deploys churn-every-2-min and serves it; keep it running
```
Open the deployment in the Prefect Cloud dashboard: a new run appears every 2 minutes with its logs and artifacts.

**Local dashboard** (http://127.0.0.1:4200), for testing:
```bash
prefect server start                       # terminal 1
export PREFECT_API_URL=http://127.0.0.1:4200/api
python pipeline.py                         # terminal 2
```

One-off run: `python pipeline.py --once`

**API client script** (`api_client.py`): set `PREFECT_API_URL` (and `PREFECT_API_KEY` for Cloud) and run `python api_client.py`. Its last call, `/admin/version`, works only on a local server and returns 404 on Prefect Cloud.

## 5. Repository contents
| Path | Purpose |
|---|---|
| `pipeline.py` | Prefect flow: ingest → preprocess → EDA → report |
| `api_client.py` | Python script calling the Prefect REST API |
| `Prefect API.postman_collection.json` | Postman collection (10 requests with tests, no API key) |
| `Group11.docx` | Submission report |
| `images/` | Screenshots used in the report (pipeline, Cloud dashboard, API tests) |
| `requirements.txt` | Python dependencies |

## 6. Submission checklist
- [x] Pipeline: ingestion, preprocessing, EDA (1.2–1.4)
- [x] 2-minute schedule with logging, run on Prefect Cloud with dashboard screenshots (1.5)
- [x] Built-in API access: 10 requests, status codes verified, screenshots (3.1–3.3)
- [x] Report `Group11.docx` with screenshots, explanations and member contributions
- [ ] Demo video uploaded to Google Drive and shared

## 7. Group members and contributions
| Member | Student ID | Contribution |
|---|---|---|
| Shefeeque Mohammed | 2024AC05132 | Core pipeline (ingestion, pre-processing, EDA) |
| Ansiya AO | 2024AC05253 | Prefect Cloud integration, assignment report and supporting screenshots |
| Venkatram Sunkara | 2025AA05546 | Independent validation, REST API access, Postman collection and API testing |
| Piyush Srivastava | 2025AA05757 | Technical improvements, demo video, narration and Google Drive upload |
