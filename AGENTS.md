# CODEX HANDOFF PACKAGE — BDA5011 FINANCIAL TRANSACTION RISK SCORING PROJECT

Bu doküman Codex'e tek seferde verilecek tam aktarım paketidir.

Amaç:
Codex'in projeyi, proposal'ı, hocanın isterlerini, mevcut kod durumunu, Claude Code ile yaşanan süreci, teknik riskleri, demo hedefini ve bundan sonra nasıl ilerlemesi gerektiğini eksiksiz anlamasını sağlamak.

Önemli:
- Codex önce okuyacak, anlayacak ve raporlayacak.
- Hemen kod yazmayacak.
- Hemen notebook çalıştırmayacak.
- Hemen model eğitmeyecek.
- Hemen dashboard başlatmayacak.
- Hemen Kafka/Spark pipeline başlatmayacak.
- İlk aşama sadece proje bağlamını kavrama ve mevcut durumu raporlama olacak.

---

# 0. HIGH-LEVEL CONTEXT

We are switching from Claude Code to Codex for this project.

This is a graduate-level Big Data & AI term project for BDA5011.

Project title:

Near-Real-Time Financial Transaction Risk Scoring and Alert Prioritization Pipeline

Authors:
- Murat Korkmaz
- Süleyman Sarıtaş

The project is based on a previously submitted IEEE proposal.

The submitted proposal is not just an idea document anymore; it is a binding architectural contract. The implementation should remain aligned with it, but demo reliability and code explainability are more important than pretending to build a production-grade banking system.

The final project must be runnable locally and demonstrable live in class.

The project must work on:
- macOS: Murat
- Windows: Süleyman

The project must therefore be cross-platform.

Infrastructure should use Docker Compose as much as possible.

No native Kafka or MongoDB installations should be required.

---

# 1. WHAT HAPPENED BEFORE CODEX

We first developed the project proposal with Claude/ChatGPT assistance.

The final submitted proposal became a 7-page IEEE-style document.

The final proposal includes:
- concise business/system-oriented title
- author names and emails
- dataset link visibly inside the main text
- Kafka, Spark Structured Streaming, MongoDB, Spark MLlib architecture
- risk scoring formula
- alert prioritization
- reason codes
- MongoDB schemas
- architecture diagram
- performance evaluation plan
- limitations and future work
- references including ULB Kaggle dataset

The final proposal file should be in `/docs/proposal.pdf`.

Instructor submission guideline file should be in `/docs/project_submission_guidelines.pdf`.

Original proposal guideline should be in `/docs/proposal_guidelines.pdf`.

Then we started using Claude Code in VS Code to generate the implementation.

Problem:
Claude Code was supposed to be in planning mode, but it was accidentally in an execution / auto-edit mode and generated a codebase before the environment was fully ready.

Claude Code generated multiple files:
- docker/docker-compose.yml
- src/utils/config.py
- src/utils/schemas.py
- src/producer/kafka_producer.py
- src/streaming/consumer.py
- src/streaming/risk_scoring.py
- src/streaming/reason_codes.py
- src/streaming/mongo_sink.py
- src/dashboard/app.py
- notebooks/01_eda.ipynb
- notebooks/02_preprocessing.ipynb
- notebooks/03_model_training.ipynb
- scripts/demo_query.py
- scripts/reset.py
- README.md
- requirements.txt
- .env.example
- .gitignore
- .gitattributes

However, most of these files have not been fully tested end-to-end.

Important:
Do not blindly trust the generated code.
Inspect it first.

Known previous issues:
- Java was initially missing.
- Docker was initially missing.
- Dataset was manually downloaded later.
- Docker Compose may use invalid Bitnami Kafka/ZooKeeper image tags.
- Disk space was low.
- Docker images failed to download because of disk space and/or unavailable image tags.
- We ran `docker system prune -a` and reclaimed around 1 GB.
- MongoDB image `mongo:7.0` had been pulled at some point, then removed during prune.
- Old Docker image `olid-api:latest` was removed.
- The project has not yet been proven to run.

---

# 2. CURRENT LOCAL ENVIRONMENT STATE FROM PREVIOUS TERMINAL OUTPUT

The user is on macOS, Apple Silicon.

Terminal output showed:

uname equivalent:
- Darwin Mac-mini.local
- ARM64 Apple Silicon

Python:
- Python 3.10.2

Shell:
- /bin/zsh

Docker:
- Docker Desktop is now installed and running.
- `docker --version` output:

Docker version 29.5.2, build 79eb04c

- `docker ps` output showed no running containers:

CONTAINER ID   IMAGE     COMMAND   CREATED   STATUS    PORTS     NAMES

Java:
- Java 17 was installed via Homebrew.
- Java version output showed:

openjdk version "17.0.19" 2026-04-21
OpenJDK Runtime Environment Homebrew (build 17.0.19+0)
OpenJDK 64-Bit Server VM Homebrew (build 17.0.19+0, mixed mode, sharing)

Python dependencies:
- `pip3 install -r requirements.txt` was attempted.
- It installed many packages.
- PySpark installation likely happened, but should be verified again.
- There was a minor dependency conflict warning involving `tinycss2` and `weasyprint`, but that likely does not matter for this project.

PySpark:
- A PySpark verification command was run and Spark started.
- It printed normal Spark local warnings about hostname resolving to loopback.
- It seemed to work, but this must be verified again cleanly.

Disk:
- `df -h /` showed very low available space earlier.
- Example output:

Filesystem        Size    Used   Avail Capacity iused ifree %iused  Mounted on
/dev/disk3s1s1   228Gi    11Gi   1.4Gi    89%    453k   15M    3%   /

This output is strange because Used appears low but Available is also low, likely due to APFS container/shared volume behavior. Treat disk space as a real risk.

Folder sizes checked:
- ~/Downloads around 2.2G
- ~/Library/Caches around 6.2G

Docker cleanup:
- `docker system prune -a` was run.
- It reclaimed around 1.013GB.
- Removed images included:
  - mongo:7.0
  - olid-api:latest

Dataset:
- Dataset was manually downloaded from Kaggle.
- It should now be placed under:

data/raw/creditcard.csv

Expected size:
- Around 144 MB

Dataset URL:
https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud

Codex must verify this file exists before any data-related work.

---

# 3. SUBMITTED PROPOSAL SUMMARY

The submitted proposal is titled:

Near-Real-Time Financial Transaction Risk Scoring and Alert Prioritization Pipeline

Core idea:
A near-real-time financial transaction risk scoring and alert prioritization system using:
- Apache Kafka for simulated transaction ingestion
- Spark Structured Streaming for near-real-time processing
- Spark MLlib for distributed machine learning inference
- MongoDB for NoSQL persistence
- Plotly Dash for local dashboard visualization

This is not just fraud detection.
It is risk scoring + alert prioritization.

The business problem:
Financial institutions do not only need to detect fraud. They must also decide which alerts should be investigated first. Fraud teams face limited analyst capacity, so alert prioritization matters.

The project should output:
1. fraud/anomaly prediction
2. model-derived fraud probability or risk score
3. alert priority level: Low, Medium, High, Critical
4. persistent record in MongoDB
5. dashboard view for operational decision support

---

# 4. DATASET

Dataset:
ULB Credit Card Fraud Detection Dataset

Source:
Kaggle / ULB Machine Learning Group

URL:
https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud

Important properties:
- 284,807 transactions
- 492 fraudulent transactions
- fraud ratio around 0.17%
- 30 features:
  - V1 to V28 are PCA-transformed anonymized features
  - Time
  - Amount
  - Class
- Class:
  - 0 = normal
  - 1 = fraud
- CSV file around 144 MB
- Two days of European cardholder transactions
- No missing values

Important dataset limitation:
The dataset does not contain real card IDs, customer IDs, merchant IDs, or session IDs because it is anonymized.

Therefore, the proposal uses a synthetic `session_id` only to demonstrate stateful/windowed processing.

Important honesty rule:
Synthetic `session_id` must not be overclaimed as a real behavioral fraud signal.
It is an architectural demonstration feature.

---

# 5. ARCHITECTURE FROM PROPOSAL

The proposal architecture has five layers:

1. Source Layer
   - Python Kafka producer reads the CSV dataset
   - Publishes transactions as JSON events
   - Configurable producer rate, e.g. 100 to 1000 events/sec

2. Ingestion Layer
   - Apache Kafka topic: `transactions`
   - Partitioning by synthetic `session_id`
   - Kafka provides buffering, decoupling, replayability

3. Processing Layer
   - Spark Structured Streaming
   - Micro-batch trigger around 10 seconds
   - Schema validation
   - Watermarking for late events
   - 5-minute tumbling/sliding window
   - GBTClassifier inference
   - Risk score computation
   - Priority assignment
   - Reason code generation

4. Storage Layer
   - MongoDB
   - Three collections:
     - `transactions_raw`
     - `transactions_scored`
     - `alerts`

5. Serving Layer
   - Plotly Dash dashboard
   - Polls MongoDB
   - Shows risk scores, priority levels, alerts, throughput/latency, etc.

---

# 6. LOCKED TECH STACK

Use the following stack unless there is a strong reason to deviate:

- Python
- Apache Kafka
- Spark Structured Streaming / PySpark
- Spark MLlib
- MongoDB
- Plotly Dash
- Docker Compose
- MongoDB Compass for live DB demonstration
- Jupyter notebooks for EDA/preprocessing/model training

Avoid adding heavy new tools unless absolutely necessary.

Do not switch to a completely different stack.

Streamlit may be considered only as a fallback if Plotly Dash becomes too time-consuming, but proposal says Plotly Dash, so prefer Plotly Dash.

---

# 7. ML DESIGN FROM PROPOSAL

Primary model:
- Spark MLlib GBTClassifier

Baseline model:
- Spark MLlib RandomForestClassifier

Class imbalance strategy:
- Class-weighted training using Spark MLlib `weightCol`

SMOTE:
- Optional offline baseline only
- Not part of the main Spark streaming architecture
- Do not make SMOTE the primary strategy

Evaluation metrics:
- AUPRC as primary ranking metric because the dataset is heavily imbalanced
- Fraud-class F1-score
- Fraud-class recall
- Fraud-class precision
- Confusion matrix
- Precision-recall curve

Do not emphasize accuracy because accuracy is misleading at 0.17% fraud rate.

Proposal target metrics:
- GBT fraud F1 >= 0.78
- GBT fraud recall >= 0.75
- GBT fraud precision >= 0.70
- GBT AUPRC >= 0.65
- RF baseline lower targets

Important:
These were proposal targets, not guaranteed actual results.
Final paper must report actual measured values honestly.

---

# 8. RISK SCORING FORMULA

Risk score formula locked by proposal:

P_score = 0.6 * p_fraud + 0.2 * amount_norm + 0.2 * velocity_norm

Where:
- `p_fraud` = model output fraud probability or relative score
- `amount_norm` = normalized transaction amount
- `velocity_norm` = normalized rolling transaction count / session activity

Important honesty note:
If probability calibration is not implemented, say the model output is used as a relative ranking signal, not a fully calibrated probability.

Priority thresholds:

Low:
P_score < 0.30

Medium:
0.30 <= P_score < 0.60

High:
0.60 <= P_score < 0.85

Critical:
P_score >= 0.85

High and Critical should be inserted into `alerts`.

Low and Medium may be stored only in `transactions_scored`.

---

# 9. REASON CODES

Each High/Critical alert should include one or more reason codes.

Required reason codes:

1. HIGH_MODEL_SCORE
   - Trigger example:
     p_fraud >= 0.70

2. HIGH_TRANSACTION_AMOUNT
   - Trigger example:
     amount_norm >= 0.80

3. HIGH_WINDOW_ACTIVITY
   - Trigger example:
     velocity_norm >= 0.75

4. UNUSUAL_TIME_PATTERN
   - Trigger example:
     hour of day between 0 and 5

Important:
These are not SHAP explanations.
These are lightweight operational reason codes for a proof-of-concept.

Do not overclaim explainability.

---

# 10. MONGODB DESIGN FROM PROPOSAL

MongoDB database should include three collections.

Collection 1:
`transactions_raw`

Purpose:
Store raw Kafka events before scoring.

Expected fields:
- transaction_id
- event_timestamp or timestamp
- Time
- Amount
- V1-V28
- Class
- session_id

Collection 2:
`transactions_scored`

Purpose:
Store all enriched/scored transactions.

Expected fields:
- transaction_id
- timestamp / event_timestamp
- amount
- predicted_label
- fraud_probability
- priority_score
- priority_level
- model_version
- processing_time_ms
- reason_codes maybe optional here
- session_id

Collection 3:
`alerts`

Purpose:
Store only High and Critical cases for operational review.

Expected fields:
- transaction_id
- priority_level
- risk_score or priority_score
- reason_codes
- created_at
- alert_status
- fraud_probability
- amount

Alert status values:
- open
- under_review
- closed
- false_positive

Important:
For demo, MongoDB Compass should be used to show these collections live.

Example MongoDB Compass filters should eventually be ready:

Filter High/Critical alerts:
{ "priority_level": { "$in": ["High", "Critical"] } }

Filter Critical only:
{ "priority_level": "Critical" }

Find model-score reason code:
{ "reason_codes": "HIGH_MODEL_SCORE" }

Show high risk score:
{ "priority_score": { "$gte": 0.85 } }

---

# 11. LIVE DEMO REQUIREMENTS

The live demo is the most important part.

Instructor cares about:
- working code
- explainable code
- live demo
- all group members able to answer questions
- no excuses for technical failures
- README and source code
- presentation
- dataset link
- final paper / LaTeX ZIP

Demo should be 6-8 minutes ideally.

Demo must show:
- raw dataset preview
- label distribution: normal vs fraud
- EDA charts
- preprocessing steps
- model/risk scoring output
- MongoDB Compass with collections
- local dashboard
- live or simulated transaction flow
- alerts appearing

Demo should not depend on internet access.

Everything needed should be local:
- dataset local
- Docker images already pulled
- Python packages installed
- model already trained and serialized
- fallback sample outputs available

---

# 12. FALLBACK DEMO REQUIREMENT

There must be a fallback mode.

Reason:
Kafka/Spark/Docker can fail during live demo.

Fallback mode should:
- skip Kafka/Spark
- load prepared scored transactions from local CSV/JSON into MongoDB
- allow dashboard to show data from MongoDB
- allow MongoDB Compass demo
- allow terminal replay of 20 sample transactions
- be clearly labeled as fallback/demo mode

Fallback must be honest:
Do not pretend fallback is the full Kafka/Spark pipeline.

---

# 13. EXECUTION MODES TO EVENTUALLY SUPPORT

The implementation should eventually support three execution modes:

1. demo-lite
   - 200 to 1000 sample transactions
   - fast startup
   - best for classroom demo
   - produces visible alerts quickly

2. full-pipeline
   - Kafka + Spark + MongoDB
   - larger dataset portion
   - used for final testing and architecture demonstration

3. fallback
   - no Kafka/Spark dependency
   - loads precomputed scored transactions into MongoDB
   - dashboard reads from MongoDB
   - used only if live infrastructure fails

---

# 14. DASHBOARD REQUIREMENTS

The local dashboard should preferably be Plotly Dash.

It should run in browser, likely:
http://localhost:8050

It should show:
- MongoDB connection status
- total processed transactions
- normal vs fraud label counts
- Low / Medium / High / Critical priority counts
- latest scored transactions
- latest High/Critical alerts
- risk score distribution
- reason codes
- maybe throughput/latency if easy

Keep dashboard simple and stable.
Do not over-engineer it.

---

# 15. README REQUIREMENTS

README must eventually include:

- project title
- authors
- business problem
- architecture overview
- dataset source and link
- folder structure
- prerequisites
  - Python version
  - Java version
  - Docker Desktop
  - MongoDB Compass
- setup instructions for macOS
- setup instructions for Windows
- how to place dataset
- how to start Docker services
- how to run EDA
- how to train model
- how to run demo-lite
- how to run full-pipeline
- how to run fallback
- how to open dashboard
- how to inspect MongoDB collections
- demo script
- troubleshooting
- limitations
- references

---

# 16. FINAL SUBMISSION PACKAGE

Final submission should eventually look like:

/final_submission
  /presentation
    project_presentation.pptx
  /paper
    latex_project_zip.zip
    final_project_paper.pdf
  /source_code
    project source files
    README.md
  /dataset
    dataset_sample.csv or download_instructions.txt
  /sample_outputs
    screenshots
    sample_results.csv
    demo_video_optional.mp4

The final paper must use BibTeX references, not hard-coded references.

Implementation should save outputs and figures under reusable directories like:
- /figures
- /sample_outputs
- /results

---

# 17. CODING STYLE RULES

Code must be simple enough for students to explain in live Q&A.

Prefer:
- explicit procedural code
- clear function names
- short modules
- docstrings
- comments explaining why
- relative paths
- `.env` configuration
- cross-platform logic

Avoid:
- deep class hierarchies
- clever metaprogramming
- hidden magic
- excessive abstraction
- OS-specific hard-coded paths
- over-engineering
- unnecessary cloud dependencies

---

# 18. BIG DATA / ARCHITECTURE HONESTY RULES

This project must demonstrate Big Data architecture thinking.

Whenever explaining implementation, connect to:
- ingestion
- buffering
- streaming / micro-batch processing
- state/windowing
- storage
- serving/dashboard
- scalability
- fault tolerance
- latency
- class imbalance
- operational alerting

But do not overclaim:
- This is not production-grade fraud detection.
- This is not strict real-time.
- This is not a calibrated probability system unless calibration is implemented.
- This is not true card-level behavior because dataset lacks card IDs.
- Synthetic session_id is for architecture demonstration.

---

# 19. CURRENT TECHNICAL RISKS

Known risks right now:

1. Disk space low
   - Docker images may fail.
   - Need to verify `df -h /` and Docker disk usage.

2. Existing Docker Compose may be broken
   - It may use Bitnami Kafka/ZooKeeper tags that no longer exist.
   - Need to inspect and likely replace.

3. Kafka setup complexity
   - ZooKeeper-based setup may be outdated.
   - KRaft single-node Kafka may be simpler.
   - But Confluent KRaft env vars must be correct.

4. Spark + Kafka connector compatibility
   - PySpark version and Kafka connector package must match.
   - If using Spark 3.5.3, connector should align.

5. Model training time and complexity
   - Full GBT training on full dataset may take time.
   - Need demo-lite and maybe pre-trained model.

6. Dashboard dependency
   - Dash should not depend on Kafka directly.
   - It should read from MongoDB so fallback also works.

7. Windows compatibility
   - Avoid macOS-only scripts.
   - Avoid absolute paths.
   - Provide PowerShell or pure Python alternatives.

---

# 20. IMMEDIATE INSTRUCTIONS TO CODEX

First create or update `AGENTS.md` in the repository root using the contents in the next section.

Then execute only the "First Pass Understanding Task".

Do not execute the infrastructure stabilization task until explicitly approved.

---

# 21. AGENTS.md CONTENT TO CREATE

Create or update a file named `AGENTS.md` in the repository root with the following exact content:

================================================================================
# AGENTS.md — BDA5011 Financial Transaction Risk Scoring Project

## Project Identity

This repository implements the BDA5011 Big Data & AI term project:

Near-Real-Time Financial Transaction Risk Scoring and Alert Prioritization Pipeline

Authors:
- Murat Korkmaz
- Süleyman Sarıtaş

The submitted IEEE proposal is located under `/docs/proposal.pdf`.
The instructor submission requirements are under `/docs/project_submission_guidelines.pdf`.
The original proposal guideline is under `/docs/proposal_guidelines.pdf`.

Before making architectural or implementation decisions, read these documents and treat them as binding context.

## Current Goal

The immediate goal is not to add new features.

The immediate goal is to stabilize and verify the local development environment, then gradually make the project runnable for a live classroom demo.

Priority order:

1. Environment stability
2. Docker infrastructure
3. Dataset verification
4. MongoDB connectivity
5. Basic model/risk scoring loop
6. Dashboard
7. Kafka/Spark integration
8. Final demo polish
9. Presentation and final paper outputs

## Project Architecture from Proposal

The submitted proposal defines the following architecture:

- Dataset: ULB Credit Card Fraud Detection dataset from Kaggle
- Ingestion: Apache Kafka
- Processing: Spark Structured Streaming, near-real-time micro-batch mode
- ML: Spark MLlib GBTClassifier as primary model, RandomForest as baseline
- Storage: MongoDB with three collections:
  - `transactions_raw`
  - `transactions_scored`
  - `alerts`
- UI: Plotly Dash local dashboard

Risk score formula:

P_score = 0.6 * p_fraud + 0.2 * amount_norm + 0.2 * velocity_norm

Priority thresholds:

Low      : P_score < 0.30
Medium   : 0.30 <= P_score < 0.60
High     : 0.60 <= P_score < 0.85
Critical : P_score >= 0.85

Reason codes:

HIGH_MODEL_SCORE
HIGH_TRANSACTION_AMOUNT
HIGH_WINDOW_ACTIVITY
UNUSUAL_TIME_PATTERN

## Important Honesty Constraints

This is a proof-of-concept project, not a production banking deployment.

Do not overclaim:
- Do not claim strict real-time processing. Use “near-real-time”.
- Do not claim true exactly-once processing unless fully proven.
- Use “effective exactly-once through checkpointing and idempotent writes” only if implemented.
- Do not claim calibrated probability unless calibration is actually implemented.
- Do not hide simplifications. Label them clearly as PoC simplifications.

## Live Demo Philosophy

The demo must work under pressure.

Reliability outranks architectural purity.

Use this build philosophy:

First make the engine run, then add the turbo.

Implementation order should be:

Dataset → Preprocessing → Model/Risk Score → MongoDB → Dashboard → Kafka/Spark

Do not build a fragile full-stack pipeline before the basic loop works.

## Current Known State

Claude Code previously generated an initial codebase, but it was not fully tested.

Known issues from the previous session:

1. Java was initially missing but Java 17 has now been installed.
2. Docker Desktop is installed and running.
3. Dataset `creditcard.csv` has been manually downloaded and placed under `data/raw/`.
4. Disk space was low.
5. `docker system prune -a` was run and reclaimed around 1 GB.
6. Existing `docker/docker-compose.yml` may use unavailable Bitnami Kafka/ZooKeeper images.
7. Docker infrastructure has not yet been fully verified.
8. Kafka and MongoDB containers are not yet confirmed working.
9. Notebooks and pipeline have not yet been executed end-to-end.

## Immediate Task Discipline

When asked to work:

1. First inspect files.
2. Report what exists.
3. Do not rewrite large parts of the project without asking.
4. Prefer minimal, explainable changes.
5. Show command output when running setup or tests.
6. Stop after each major checkpoint and report status.

## Coding Style

Code must be simple enough for students to explain in a live Q&A.

Prefer:
- Explicit procedural code
- Clear function names
- Small modules
- Docstrings explaining what and why
- Inline comments for non-trivial logic
- `.env` configuration
- Relative paths
- Cross-platform commands

Avoid:
- Clever abstractions
- Deep inheritance
- Over-engineering
- Hidden magic
- Hard-coded absolute paths
- OS-specific scripts as the only option

## Cross-Platform Requirements

The project must work on:

- macOS: Murat
- Windows: Süleyman

Use:
- Docker Compose for infrastructure
- Python virtual environment instructions for both OS
- Relative paths
- `.env` configuration
- README instructions for macOS and Windows

If scripts are created, provide both:
- `.sh` for macOS/Linux
- `.ps1` or `.bat` for Windows

## Demo Requirements

The final live demo should show:

- Raw dataset preview
- Label distribution: fraud vs normal
- EDA visualizations
- Data preprocessing steps
- MongoDB Compass showing database contents
- `transactions_raw`
- `transactions_scored`
- `alerts`
- Terminal command that sends or replays sample transactions
- Dashboard showing:
  - total processed transactions
  - normal/fraud count
  - Low/Medium/High/Critical priority counts
  - latest scored transactions
  - latest High/Critical alerts
  - risk score distribution
  - reason codes
  - MongoDB connection status

## Fallback Requirement

There must be a fallback demo if Kafka or Spark fails.

Fallback should include:
- Pre-generated scored sample output
- A script that loads sample scored transactions into MongoDB without Kafka/Spark
- Dashboard reading from MongoDB
- Saved screenshots
- Optional short demo video

This fallback must be honest and labeled as fallback/demo mode.

## Final Deliverables

Final submission package should eventually contain:

/final_submission
  /presentation
    project_presentation.pptx
  /paper
    latex_project_zip.zip
    final_project_paper.pdf
  /source_code
    project source files
    README.md
  /dataset
    dataset_sample.csv or download_instructions.txt
  /sample_outputs
    screenshots
    sample_results.csv
    demo_video_optional.mp4

The final paper must use BibTeX references, not hard-coded references.

## Current Immediate Priority

Before running notebooks or pipeline:

1. Check disk space.
2. Check Docker state.
3. Inspect `docker/docker-compose.yml`.
4. Fix Docker Compose if necessary.
5. Verify Kafka container.
6. Verify MongoDB container.
7. Verify dataset exists.
8. Stop and report.

Do not train models yet.
Do not run notebooks yet.
Do not start the dashboard yet.
Do not add features yet.
================================================================================

---

# 22. FIRST PASS UNDERSTANDING TASK FOR CODEX

After creating/updating `AGENTS.md`, do this first-pass task.

Read and understand the project.

Important:
- First read `AGENTS.md`.
- Then inspect the repository structure.
- Then read the documents under `/docs`:
  - `proposal.pdf`
  - `project_submission_guidelines.pdf`
  - `proposal_guidelines.pdf`
- Then inspect the current generated files, especially:
  - `docker/docker-compose.yml`
  - `requirements.txt`
  - `README.md`
  - `src/`
  - `notebooks/`
  - `scripts/`

Do not modify any file except creating/updating `AGENTS.md`.

Do not run notebooks.
Do not train models.
Do not start the pipeline.
Do not start the dashboard.
Do not change docker-compose yet.

Your task in this first pass is only to understand the project and report:

1. What this project is trying to build.
2. What the submitted proposal requires architecturally.
3. What the instructor submission requirements imply for implementation and demo.
4. What files currently exist in the repository.
5. Which files look useful.
6. Which files look risky or untested.
7. What the current environment blockers are.
8. What the next safest checkpoint should be.
9. Whether the existing codebase follows the “First make the engine run, then add the turbo” philosophy.
10. Whether any file appears to contradict the proposal.

Known context from previous Claude Code session:
- Java 17 has been installed.
- Docker Desktop is installed and running.
- Dataset `creditcard.csv` has been downloaded and placed under `data/raw/`.
- Disk space was low.
- `docker system prune -a` was run and reclaimed around 1 GB.
- Existing Docker Compose may use unavailable Bitnami Kafka/ZooKeeper images.
- Nothing has been fully tested end-to-end yet.
- We must stabilize infrastructure first.

After reading everything, produce a concise but complete status report.

The report should include:

## A. Project Understanding
Brief summary.

## B. Proposal Commitments
Architecture, dataset, models, MongoDB, dashboard, evaluation.

## C. Instructor Deliverables
What must be delivered and demonstrated.

## D. Repository Inventory
List key files and folders.

## E. Risk Assessment
What is risky, broken, missing, or untested.

## F. Immediate Next Checkpoint
The safest next technical step.

## G. Do Not Do Yet
List what must not be run yet.

Stop after this report.

Do not proceed to infrastructure stabilization until I explicitly say:

Proceed with infrastructure stabilization.

---

# 23. INFRASTRUCTURE STABILIZATION TASK — DO NOT RUN UNTIL APPROVED

Do not perform this section until I explicitly approve the first status report.

Only after I say:

Proceed with infrastructure stabilization.

Then proceed with infrastructure stabilization only.

Do not modify notebooks.
Do not modify model code.
Do not modify dashboard code.
Do not add new features.
Do not run model training.
Do not run the full pipeline.

Task:

1. Check disk and Docker state:

Commands:
- df -h /
- docker system df
- docker ps

2. Inspect `docker/docker-compose.yml`.

3. If the compose file uses unavailable Bitnami Kafka/ZooKeeper images, fix it.

Preferred target:
- Kafka: `confluentinc/cp-kafka:7.6.1`
- MongoDB: `mongo:7.0`
- Prefer single-node Kafka in KRaft mode if stable.
- Remove ZooKeeper if using KRaft mode.
- Expose Kafka on `localhost:9092`.
- Expose MongoDB on `localhost:27017`.
- Use Docker volumes for MongoDB persistence.
- Keep the compose file cross-platform.
- Do not use hard-coded absolute paths.

4. If KRaft mode becomes too fragile, use a stable Confluent ZooKeeper + Kafka pair instead:
- `confluentinc/cp-zookeeper:7.6.1`
- `confluentinc/cp-kafka:7.6.1`

Reliability is more important than ideological minimalism.

5. Before running Docker Compose, show the updated `docker/docker-compose.yml`.

6. Then run:
- cd docker
- docker compose up -d
- docker compose ps

7. Verify Kafka:
- List topics from inside the Kafka container.
- Empty output is okay; command must run without error.

8. Verify MongoDB:
- Run `mongosh --eval "db.adminCommand('ping')"` inside MongoDB container.
- It must return `{ ok: 1 }`.

9. Verify dataset:
- Confirm `data/raw/creditcard.csv` exists and is approximately 144 MB.

10. Stop after infrastructure verification and report a table:

| Component | Status | Notes |
|---|---|---|
| Disk | OK/FAIL | ... |
| Docker | OK/FAIL | ... |
| Kafka | OK/FAIL | ... |
| MongoDB | OK/FAIL | ... |
| Dataset | OK/FAIL | ... |
| Next step | ... | ... |

Do not run notebooks.
Do not train models.
Do not run the pipeline.
Do not start the dashboard.

---

# 24. AFTER INFRASTRUCTURE — FUTURE TASKS, DO NOT RUN YET

These are future steps. Do not execute now.

## Future Checkpoint 1 — Dataset and EDA

Goals:
- Verify CSV schema.
- Preview dataset.
- Show label distribution.
- Generate basic EDA figures.
- Save figures under `/figures` or `/sample_outputs`.

Do not do this until infrastructure is stable.

## Future Checkpoint 2 — Preprocessing

Goals:
- Validate preprocessing notebook or script.
- Make sure transformations are consistent with streaming inference.
- Avoid contradictions like training on scaled features while streaming sends raw features unless handled clearly.
- Generate reusable processed sample.

## Future Checkpoint 3 — Model Training

Goals:
- Train GBTClassifier and RandomForest baseline.
- Save model artifacts.
- Save metrics.
- Save confusion matrix and PR curve.
- Keep runtime acceptable.

Potential issue to inspect:
If tree models use raw `Time` and `Amount`, scaling may not be necessary.
If proposal says RobustScaler/MinMaxScaler, either implement consistently or explain simplification honestly.

## Future Checkpoint 4 — MongoDB Basic Loop

Goals:
- Insert raw/scored/alert records into MongoDB without Kafka/Spark first.
- Verify dashboard can read them.
- This is the “engine”.

## Future Checkpoint 5 — Dashboard

Goals:
- Show basic counts and latest alerts.
- Must work even in fallback mode.
- Should read from MongoDB only.

## Future Checkpoint 6 — Kafka Producer

Goals:
- Send JSON transaction events to Kafka.
- Configurable rate.
- Use local CSV.
- Partition by session_id if possible.

## Future Checkpoint 7 — Spark Consumer

Goals:
- Read from Kafka.
- Parse schema.
- Apply scoring.
- Write MongoDB.
- Keep it simple and explainable.

## Future Checkpoint 8 — Demo Script

Goals:
- Clean start instructions.
- Demo-lite command.
- Fallback command.
- MongoDB Compass filters.
- Dashboard URL.
- Q&A notes.

---

# 25. FINAL REMINDER TO CODEX

You are not starting from zero.

There is already a generated codebase, but it may be partially wrong or untested.

Your job is to stabilize, not to impress.

Do not over-engineer.

Do not rewrite the whole project unless absolutely necessary.

The professor will likely care more about:
- Does it run?
- Can the students explain it?
- Does it match the proposal?
- Does it show Big Data architecture?
- Does it show NoSQL?
- Does it show AI/ML?
- Does it show dashboard/visualization?
- Is there a live demo?
- Is there a fallback?
- Is the final submission package organized?

Start with AGENTS.md, then first-pass understanding report only.