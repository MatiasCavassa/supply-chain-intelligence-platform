# Presentation Layer, Report Architecture & Org App

## Overview
The presentation layer delivers interactive supply chain analytics, ML model evaluation, 90-day forward risk/cost forecasting, AI-grounded Q&A, and closed-loop ticket governance through Power BI PBIR reports and a role-based Microsoft Fabric Org App (**Supply Chain Intelligence Portal**).

## Repository Report Artifact (`bi/Reports/`)
- `bi/Reports/Supply_Chain_Intelligense_Platform_Data_Scientist.Report` — Canonical PBIR report definition (`1280x720` `FitToPage` canvas, `Storm` custom theme over `CY26SU07`) containing all 13 report pages across analytical, operational, tooltip/drillthrough, and AI training views.

## Report Pages (`13 Pages`)

### Visible Analytical & Governance Pages (`6 Pages`)
1. **Landing Page** (`54a8c614508015c0db10`) — Executive entry point comparing historical vs. predicted order volume, late delivery risk, net sales, and operational cost across dynamic dimensional selectors.
2. **Exploratory Data Analysis** (`017548bb6007c0a45642`) — Historical supply chain performance, shipping delay distributions, geographic/category patterns, and baseline KPIs.
3. **Model Performance** (`3f5e44f0bb292a69e25a`) — Classification and regression scorecards comparing AutoML model metrics (`Accuracy %`, `Precision %`, `Recall %`, `F1 Score %`, `ML - Cost MAE ($)`, `ML - Cost Accuracy %`, `ML - Forecasted Profit Margin %`).
4. **Predictive Insights - Incoming orders** (`e7b13ccb4fbdfcb5ef9d`) — Pre-filtered to `Data_Split = "Future_Forecast"`, surfacing 90-day simulated order volume, predicted late-delivery risk, and forecasted operational cost.
5. **ModelFeedback** (`8980338c6428862066e8`) — Embedded feedback submission experience enabling users to log forecast/operational review tickets via the Canvas App -> Power Automate -> `dbo.sp_Upsert_Forecast_Ticket` workflow.
6. **TicketTriage** (`a0f0b3046651f44fab91`) — Data Scientist triage view for reviewing submitted tickets, updating `Ticket_Status` (`Submitted`, `In Review`, `Addressed`, `Disregarded`), and recording `Resolution_Notes`.

### Hidden Tooltip & Drillthrough Pages (`4 Pages`)
- **Key Influencers Map Tooltip** (`8d11139622ae6eb667b4`) — Hover tooltip providing geographic context and key driver breakdowns.
- **Volume and Sales Risk Tooltip** (`c243f30ae169d2488902`) — Hover tooltip detailing order volume and late-risk distributions.
- **Historical Order Details** (`19db22a13c3dd0febbb0`) — Drillthrough page inspecting historical order-level records and realized delivery/cost metrics.
- **Incoming Order Details** (`a965991b2b84ec36c64e`) — Drillthrough page bound to `Order_Id`, customer hierarchy (`Customer_Country`, `Customer_State`, `Customer_City`, `Customer_Lname`), and date hierarchy (`Year`, `Quarter_Name`, `Week_Of_Year`, `Day_Of_Month`) to inspect individual 90-day forecasted orders.

### Hidden AI Verified Answers Pages (`3 Pages`)
- **AI_Verified_Answers_EDA** (`1f409d4f7211b72b983c`) — Curated visuals used to train and ground AI verified answers for exploratory historical queries.
- **AI_Verified_Answers_MP** (`68490367c56963a69ae4`) — Curated visuals used to train and ground AI verified answers for model performance and evaluation metrics.
- **AI_Verified_Answers_PI** (`a1633ca4f330780df8c5`) — Curated visuals used to train and ground AI verified answers for predictive insights and 90-day forecast queries.

## Fabric Org App & Role-Based Audiences (`Supply Chain Intelligence Portal`)
Rather than committing workspace-specific `.OrgApp` metadata wrappers to GitHub, audience routing is managed in the Fabric workspace and documented here:
- **Business Users Audience:** Surfaces the tailored business reporting experience (`Supply_Chain_Intelligense_Platform_Business_Users`), the **Copilot Studio** business assistant (`Copilot Chat Iframe`), and the business feedback form (`Ticket_Form_Business_Users`) for submitting forecast review tickets.
- **Data Scientist Audience:** Surfaces the full technical report (`Supply_Chain_Intelligense_Platform_Data_Scientist`), model evaluation scorecards, drillthrough diagnostics, and the combined feedback & triage workspace (`Ticket_Form_and_Triage_Data_Scientist`).

### Canvas App, Power Automate & Copilot Studio Agent
- **Business Feedback Form & Canvas App (`Ticket_Form_Business_Users` / `ModelFeedback`):** Business users submit forecast and operational review tickets with context (`Data_Split`, `Model_Name`, and order/product/customer attributes) through the embedded feedback experience.
- **Data Scientist Triage View (`Ticket_Form_and_Triage_Data_Scientist` / `TicketTriage`):** Data scientists review incoming tickets, update `Ticket_Status` (`Submitted`, `In Review`, `Addressed`, `Disregarded`), and record `Resolution_Notes`.
- **Power Automate Write-Back Flow:** Triggered from the Canvas App to execute `dbo.sp_Upsert_Forecast_Ticket` on the governance warehouse (`dw_supply_chain_governance`), generating sequential `TCK-XXXX` IDs on insert or updating status, notes, and `Updated_At` on existing tickets.
- **Fabric Data Agent & Copilot Studio Agent Workflow:** A Fabric Data Agent acts as the underlying child agent grounded on the Gold Semantic Model / analytical data, wrapped by the Copilot Studio agent (`Copilot Chat Iframe`) with an internal workflow/action that also calls `dbo.sp_Upsert_Forecast_Ticket` to create or update tickets conversationally.