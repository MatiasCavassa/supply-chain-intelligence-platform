# Supply Chain Intelligence Platform

End-to-end supply chain analytics, predictive modeling, conversational BI, and exception triage built with **Microsoft Fabric**, **Azure Blob Storage**, **Power BI**, and **Microsoft Copilot Studio**.

> **Project Walkthrough & Architecture Notes:** Designed to demonstrate how data engineering, machine learning, semantic modeling, AI agents, and operational workflows connect into a single governed solution.

## Solution Overview
Supply chain teams need both **forward-looking risk/cost visibility** and **actionable follow-through**. This solution combines:
- **Medallion Architecture (`Bronze` → `Silver` → `Gold` + `Governance Warehouse`)**: Staged ingestion via Dataflow Gen2, interactive cleansing and feature engineering via Data Wrangler in [`nb_silver_cleaning_and_wrangling.ipynb`](./notebooks/nb_silver_cleaning_and_wrangling.ipynb) (see [Silver Layer notes](./docs/silver-layer-wrangling.md)), exploratory analysis and hierarchy discovery in [`nb_exploratory_data_analysis_and_hierarchies.ipynb`](./notebooks/nb_exploratory_data_analysis_and_hierarchies.ipynb) (see [EDA notes](./docs/exploratory-data-analysis.md)), order-level feature engineering in [`nb_feature_engineering.ipynb`](./notebooks/nb_feature_engineering.ipynb) (see [Feature Engineering notes](./docs/feature-engineering.md)), predictive AutoML modeling in [`automl_late_delivery_risk.ipynb`](./notebooks/automl_late_delivery_risk.ipynb) (see [Late Delivery Risk AutoML notes](./docs/automl-late-delivery-risk.md)) and [`nb_automl_derieved_operational_cost.ipynb`](./notebooks/nb_automl_derieved_operational_cost.ipynb) (see [Derived Operational Cost AutoML notes](./docs/automl-derived-operational-cost.md)), Gold Star Schema modeling in [`nb_gold_star_schema.ipynb`](./notebooks/nb_gold_star_schema.ipynb) (see [Star Schema notes](./docs/star-schema-modeling.md)), 90-day forward demand simulation and scoring in [`nb_gold_future_simulation_scoring.ipynb`](./notebooks/nb_gold_future_simulation_scoring.ipynb) (see [Gold Future Simulation & Scoring notes](./docs/gold-future-simulation-scoring.md)), and a governance layer for ticket triage and feedback write-back.
- **Resilient Pipeline Orchestration (`pl_supply_chain_daily_orchestration`)**: Automated Fabric Data Pipeline coordinating sequential ingestion/wrangling, parallel AutoML batch scoring, conditional Gold layer branching, and semantic model refresh.
- **Predictive ML & 90-Day Simulation**: Models for **Late Delivery Risk** and **Derived Operational Cost** (capturing cases where costs after discounts outweigh profit), paired with a 90-day simulated order batch scored through the models.
- **Semantic Model & Analytics Layer**: Models Gold fact, dimension, ML prediction, and model-metric tables alongside folder-organized measures (`_measures`), dynamic/what-if parameters, window slicers, and `Forecast_Feedback_Tickets` (see [Semantic Model documentation](./docs/semantic-model.md)).
- **Role-Based Fabric Org App (`Supply Chain Intelligence Portal`)**: Routes two audiences to tailored views—**Business Users** (executive/operational reporting, Copilot Studio assistant, and business feedback submission) and **Data Scientists** (full technical report in `bi/Reports/`, model performance scorecards, drillthrough diagnostics, and the **TicketTriage** workflow; see [Presentation Layer & Org App](./docs/presentation-and-app.md)).
- **AI Agent & Ticketing Loop**: A **Copilot Studio** agent grounded on a **Fabric Data Agent** and the **Gold Semantic Model** to answer business questions, alongside a ticket/feedback write-back workflow.
- **Feedback Triage & Write-Back**: Captures and updates forecast review tickets in `dbo.Forecast_Feedback_Tickets` via `dbo.sp_Upsert_Forecast_Ticket`, triggered by a Power Automate flow from the Canvas App and a Copilot Studio agent workflow (see [Feedback Triage & Write-Back Governance](./docs/governance-writeback.md)).

## Visual Tour

- **Fabric Task Flow:** ![Task Flow](assets/01-task-flow.png)
- **Pipeline & Orchestration:** ![Pipeline](assets/02-Pipeline-Orchestration.png)
- **Org App Portal & Audiences:** ![Org App Portal](assets/03-org-app-portal.png)
- **Business Report:** ![Business Report](assets/04-powerbi-business-overview.png)
- **Data Science Report — Tickets Triage:** ![Tickets Triage](assets/05-powerbi-tickets-triage.png)

## Pipeline Orchestration & Resilience
The end-to-end batch workflow is orchestrated via **`pl_supply_chain_daily_orchestration`** to balance throughput, fault isolation, and compute efficiency:

1. **Sequential Ingestion & Silver Preparation**: `Ingest Raw Data` (Dataflow Gen2) $\rightarrow$ `Cleaning and Wrangling` $\rightarrow$ `Feature Engineering`. Critical upstream failures route to an `Ingestion Fail` activity with dynamic `concat`/`coalesce` error payloads and `pipeline().RunId` context for rapid triage.
2. **Parallel ML Batch Scoring**: `Auto ML Late Delivery Risk` and `Auto ML Derived Operational Cost` execute concurrently after feature engineering to minimize runtime without table write contention.
3. **Graceful Degradation (`Check ML Scoring Success`)**: Connected via `On completion` dependencies, an `If Condition` activity evaluates whether both AutoML notebooks succeeded:
   - **True Path**: Builds `Relational Star Schema`, executes `Future Simulation Scoring` (+90-day projected orders), and triggers `Semantic model refresh`.
   - **False Path**: Still builds `Relational Star Schema` from historical/Silver records and refreshes the semantic model—skipping future simulation scoring so core BI reporting remains available even if an ML run degrades.

## Key Architectural Decisions & Trade-Offs
- **Dataflow Gen2 + Data Wrangler**: Dataflow Gen2 handles initial ingestion and structural standardization, while Data Wrangler inside a notebook supports interactive data profiling, cleansing, and reproducible Python code generation.
- **Dataflow Gen2 + Data Wrangler (~200k Rows)**: Dataflow Gen2 handles initial ingestion and structural standardization, while Data Wrangler inside a notebook supports interactive cleansing and reproducible Pandas code generation. See the [Silver Layer Cleansing & Feature Engineering notes](./docs/silver-layer-wrangling.md#data-size-disclaimer-pandas--data-wrangler-200000-rows) for the Pandas/Spark driver-memory trade-off at ~200,000 rows.
- **Graceful Degradation Over Hard Failure in Gold**: Gating only the 90-day simulation branch behind ML scoring success ensures core dimensional reporting updates reliably while preventing partial or stale predictions from entering future projections.
- **Local EDA vs. Fabric Compute (FinOps)**: Exploratory data analysis, visual profiling, and hierarchy discovery are executed locally in VS Code rather than scheduled inside the Fabric pipeline, reserving F2 capacity units for production transformations and scoring.
- **Two Power BI Reports & Two Org App Audiences**: Separates everyday business consumption and Q&A from MLOps/data science inspection and ticket triage while sharing a single analytical foundation.
- **Static Baseline Dataset in v1**: Uses a static baseline dataset from Azure Blob Storage for full-refresh ingestion in this version, with simulated incremental/streaming batches planned as a next step.

## Repository Contents
- `assets/` — Screenshots and diagrams supporting the documentation and walkthrough.
- `dataflows/` — Dataflow Gen2 Power Query template (`.pqt`) and M script (`.pq`) for Bronze layer ingestion and schema standardization.
- `pipelines/` — Fabric Data Pipeline definition/JSON export and orchestration notes for `pl_supply_chain_daily_orchestration`.
- `notebooks/` — End-to-end Python notebooks including [`nb_silver_cleaning_and_wrangling.ipynb`](./notebooks/nb_silver_cleaning_and_wrangling.ipynb), [`nb_exploratory_data_analysis_and_hierarchies.ipynb`](./notebooks/nb_exploratory_data_analysis_and_hierarchies.ipynb), [`nb_feature_engineering.ipynb`](./notebooks/nb_feature_engineering.ipynb), [`automl_late_delivery_risk.ipynb`](./notebooks/automl_late_delivery_risk.ipynb), [`nb_automl_derieved_operational_cost.ipynb`](./notebooks/nb_automl_derieved_operational_cost.ipynb), [`nb_gold_star_schema.ipynb`](./notebooks/nb_gold_star_schema.ipynb), and [`nb_gold_future_simulation_scoring.ipynb`](./notebooks/nb_gold_future_simulation_scoring.ipynb).
- `sql/` — SQL scripts for the feedback governance table (`Forecast_Feedback_Tickets.sql`) and upsert stored procedure (`sp_Upsert_Forecast_Ticket.sql`).
- `bi/` — Power BI artifacts, including the [Semantic Model](./docs/semantic-model.md) (`bi/SemanticModel/`) and the canonical Data Scientist PBIR report (`bi/Reports/Supply_Chain_Intelligense_Platform_Data_Scientist.Report`, documented in [Presentation Layer & Org App](./docs/presentation-and-app.md)).
- `docs/` — Step-by-step notes on environment setup, data modeling, [Silver Layer cleansing & wrangling](./docs/silver-layer-wrangling.md), [exploratory data analysis](./docs/exploratory-data-analysis.md), [feature engineering](./docs/feature-engineering.md), [Late Delivery Risk AutoML](./docs/automl-late-delivery-risk.md), [Derived Operational Cost AutoML](./docs/automl-derived-operational-cost.md), [Star Schema modeling](./docs/star-schema-modeling.md), [Gold Future Simulation & Scoring](./docs/gold-future-simulation-scoring.md), [Semantic Model architecture](./docs/semantic-model.md), [Presentation Layer & Org App](./docs/presentation-and-app.md), and [Feedback Triage & Write-Back Governance](./docs/governance-writeback.md).

## Future Enhancements
- Simulate incremental and streaming ingestion batches into the pipeline.
- Expand model monitoring, threshold tuning, and automated triage rules.
