# Telco Customer Churn — Automated DataOps Pipeline (AIMLCZG549)

An end-to-end automated DataOps pipeline built with **Prefect 3** for the IBM Telco Customer Churn dataset. It orchestrates data ingestion, preprocessing, exploratory data analysis (EDA), Random Forest feature importance modeling, automated 2-minute scheduled execution, and REST API triggering.

## Project Structure

```
├── api/                                           # REST API utilities / integration
├── data/
│   ├── raw/
│   │   └── WA_Fn-UseC_-Telco-Customer-Churn.csv   # Raw IBM Telco Churn dataset
│   └── processed/
│       └── cleaned_dataset.csv                    # Cleaned & normalized output
├── flows/
│   └── main_pipeline.py                           # Main Prefect @flow entrypoint
├── logs/                                          # Execution logs
├── outputs/
│   ├── plots/                                     # Generated EDA visualizations
│   └── reports/                                   # Feature importance & summary reports
├── src/                                           # Core pipeline modules (Ingestion, Preprocessing, EDA)
├── prefect.yaml                                   # Deployment & 2-minute schedule configuration
└── requirements.txt                               # Python dependencies

```

## Prerequisites

* **Python 3.10+**

* **Git**

## Setup & Installation

1. **Clone the repository:**

   ```
   git clone <YOUR_GITHUB_REPO_URL>
   cd <YOUR_REPO_FOLDER>
   
   ```

2. **Create and activate a virtual environment:**

   * **Windows (Git Bash):**

     ```
     python -m venv venv
     source venv/Scripts/activate
     
     ```

   * **Linux / macOS / AWS EC2:**

     ```
     python3 -m venv venv
     source venv/bin/activate
     
     ```

3. **Install dependencies:**

   ```
   pip install -r requirements.txt
   
   ```

4. **Update the working directory in `prefect.yaml`:**
   Open `prefect.yaml` and update `directory:` under `pull:` to match your local (or AWS EC2) project path:

   ```
   pull:
     - prefect.deployments.steps.set_working_directory:
         directory: /path/to/your/project
   
   ```

## Running the Pipeline & Orchestration

Open **two terminals** in your project directory (both with `(venv)` activated).

### Terminal 1 — Start the Prefect Server

* **Local Machine:**

  ```
  prefect server start
  
  ```

* **AWS EC2 (for external dashboard access):**

  ```
  prefect server start --host 0.0.0.0
  
  ```

### Terminal 2 — Configure, Deploy & Start the Worker

```
# Point Prefect CLI to the local server
prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api

# Create the process work pool
prefect work-pool create --type process assignment-local-pool

# Register the deployment (with 2-minute interval schedule)
prefect deploy --all

# Start the worker to poll and execute runs
prefect worker start --pool assignment-local-pool

```

*(Optional) To run the flow once directly without the scheduler:*

```
python -m flows.main_pipeline

```

## Accessing the Prefect Dashboard

Once `prefect server start` is running, open your browser and navigate to:

* **Local Machine:** `http://127.0.0.1:4200`

* **AWS EC2:** `http://<EC2_PUBLIC_IP>:4200` *(ensure TCP port `4200` is open in your EC2 Security Group)*

* **Interactive REST API Docs (Swagger):** `http://127.0.0.1:4200/docs`

In the dashboard you can monitor:

* **Dashboard:** Live flow run history, cumulative task counts, and work pool health.

* **Deployments:** `telco-churn-2min-deployment` status, 2-minute schedule, and manual **Quick Run**.

* **Runs → Artifacts:** Auto-generated Markdown EDA summary reports for each run.

## Triggering via REST API

With the server and worker running, you can trigger a pipeline run programmatically from a third terminal:

1. **Fetch the Deployment ID:**

   ```
   curl -s -X POST http://127.0.0.1:4200/api/deployments/filter \
     -H "Content-Type: application/json" \
     -d '{"deployments": {"name": {"any_": ["telco-churn-2min-deployment"]}}}'
   
   ```

2. **Trigger a Flow Run** (replace `<DEPLOYMENT_ID>` with the `"id"` returned in step 1):

   ```
   curl -X POST http://127.0.0.1:4200/api/deployments/<DEPLOYMENT_ID>/create_flow_run \
     -H "Content-Type: application/json" \
     -d '{"name": "api-triggered-run"}'
   
   ```
   <img width="1916" height="1005" alt="image" src="https://github.com/user-attachments/assets/4baf7dc7-5c1e-4cd6-80f6-31df8bcde2d8" />
   <img width="1919" height="993" alt="image" src="https://github.com/user-attachments/assets/011aefd4-09a6-45b6-a7bf-4a8871ad14c4" />
   <img width="1919" height="985" alt="image" src="https://github.com/user-attachments/assets/a756f891-db05-428d-92f2-f2ec829c5ed4" />
   <img width="1919" height="995" alt="image" src="https://github.com/user-attachments/assets/e576a208-06ea-4a24-a046-266108f301dc" />
   <img width="1919" height="999" alt="image" src="https://github.com/user-attachments/assets/20390ddf-54b7-43a0-a075-1d7f9bbb9549" />





   ## Built-in REST API Endpoints (Sub-Objective 2)

The Prefect 3 server exposes built-in REST APIs at `http://127.0.0.1:4200/api` and interactive Swagger documentation at `http://127.0.0.1:4200/docs`.

| # | Application Detail | HTTP Method & Endpoint | Expected Status | Key Details Returned |
| :--- | :--- | :--- | :--- | :--- |
| **1** | **Server Health** | `GET /api/health` | `200 OK` | Confirms the Prefect API server is live (`true`). |
| **2** | **Flows** | `POST /api/flows/filter` | `200 OK` | Flow `id`, `name` (`telco-churn-pipeline`), `created` timestamp. |
| **3** | **Deployments** | `POST /api/deployments/filter` | `200 OK` | Deployment `id`, `name` (`telco-churn-2min-deployment`), `status` (`READY`), 120s `schedule`, `work_pool_name`. |
| **4** | **Flow Runs** | `POST /api/flow_runs/filter` | `200 OK` | Recent run `name`, `state_type` (`COMPLETED`), `start_time`, `end_time`, `total_run_time`. |
