# Semantic Model Architecture (`Supply Chain Intelligence Platform`)

## Overview
The semantic model (`Supply Chain Intelligence Platform.SemanticModel`) uses a hybrid **DirectLake** and **Import** architecture. Most analytical, prediction, and slicer tables query OneLake in `directLake` mode against `lh_supplychain_300_gold` (`dbo`), while interactive parameters and what-if series use calculated `import` tables, backed by a second OneLake expression (`dw_supply_chain_governance`).

## Semantic Model Diagram

```mermaid
flowchart TB
    subgraph Sources["Fabric Data Sources"]
        direction LR
        LH["lh_supplychain_300_gold\n(DirectLake)"]
        DW["dw_supply_chain_governance\n(DirectLake / Write-Back)"]
    end

    subgraph Model["Supply Chain Intelligence Platform Semantic Model"]
        direction TB
        subgraph Dims["Conformed Dimensions"]
            D_DATE["gold_dim_date"]
            D_GEO["gold_dim_geography"]
            D_PROD["gold_dim_product"]
            D_CUST["gold_dim_customer"]
            D_SHIP["gold_dim_shipping_mode"]
        end

        FACT["gold_fact_orders\n(Historical + 90-Day Future_Forecast)"]

        subgraph Preds["ML Predictions & Governance"]
            P_LATE["gold_pred_late_delivery\n(Order_Id)"]
            P_COST["gold_pred_operational_cost\n(Order_Item_Id)"]
            M_MET["gold_ml_model_metrics"]
            TIX["Forecast_Feedback_Tickets\n(sp_Upsert_Forecast_Ticket)"]
        end

        subgraph Layer["Measures, Parameters & Slicers"]
            MEAS["_measures\n(01–07 Folders + HTML Cards)"]
            PARM["Parameters & Window Slicers\n(Risk Threshold, Dimension Explorer,\nPrediction Class Toggle, Past/Future)"]
        end
    end

    LH -->|"DirectLake Tables"| FACT
    LH -->|"DirectLake Dimensions"| Dims
    LH -->|"DirectLake Predictions & Metrics"| Preds
    DW -->|"Write-Back Tickets"| TIX

    D_DATE -->|"Order_Date -> Date"| FACT
    D_GEO -->|"Geography_Id"| FACT
    D_PROD -->|"Product_Card_Id"| FACT
    D_CUST -->|"Customer_Id"| FACT
    D_SHIP -->|"Shipping_Mode_Id"| FACT

    FACT <-->|"Order_Id (Both)"| P_LATE
    FACT <-->|"Order_Item_Id (Both)"| P_COST

    FACT --> MEAS
    Preds --> MEAS
    PARM --> MEAS
```

## Data Sources & Expressions (`expressions.tmdl`)
- **`DirectLake - lh_supplychain_300_gold`**: Primary OneLake lakehouse connection (`35434b21-7317-4076-b77f-078a79294937` in workspace `29846b14-f761-4298-a179-490643a070c0`) providing `gold_fact_orders`, prediction tables, window slicers, and `_measures`.
- **`DirectLake - dw_supply_chain_governance`**: Governance data warehouse OneLake expression (`eb300db7-7478-4b3d-8613-af4f27685c64` in workspace `29846b14-f761-4298-a179-490643a070c0`).

## Model Tables (`model.tmdl`)
- **Fact & Prediction Tables (DirectLake):**
  - `gold_fact_orders` — Order and line-item transactions (`Order_Id`, `Order_Item_Id`, `Sales`, `Sales_per_customer`, `Benefit_per_order`, `Days_for_shipping_real`, `Late_delivery_risk`, `Order_Shift`, `Order_Hour`, `Data_Split` [`Historical` vs. `Future_Forecast`], `Is_Simulated_Future`) plus calculated column `Delivery Status`.
  - `gold_pred_late_delivery` — Order-level classification outputs (`Order_Id`, `Actual_Late_Delivery_Risk`, `Predicted_Late_Delivery_Risk`, `Late_Risk_Probability`, `Data_Split`) plus calculated columns `Actual Label` and `Predicted Label`.
  - `gold_pred_operational_cost` — Line-item regression outputs (`Order_Id`, `Order_Item_Id`, `Actual_Operational_Cost`, `Predicted_Operational_Cost`, `Cost_Residual_Error`, `Data_Split`).
  - `gold_ml_model_metrics` — Registered ML evaluation metrics and winning algorithms (`Late_delivery_risk` and `Derived_Operational_Cost`).
- **Dimension & Governance Tables:**
  - Dimensions: `gold_dim_customer`, `gold_dim_date`, `gold_dim_geography`, `gold_dim_product`, `gold_dim_shipping_mode`.
  - Governance & Triage: `Forecast_Feedback_Tickets`.
- **Measures Table (DirectLake):**
  - `_measures` — Houses all report/card/color/triage/agent measures alongside a hidden `DummyCol`.
- **Parameters & Slicer Tables:**
  - `Risk Threshold` (Calculated, Import) — `GENERATESERIES(0, 1, 0.05)` with measure `Risk Threshold Value` (default `0.5`).
  - `Dimension Explorer` (Calculated, Import) — Field parameter spanning Geography (4 levels), Customer (4 levels), Product (3 levels), Shipping Mode (1 level), and Order Timing (`Order_Shift`, `Order_Hour`).
  - `Prediction Class Toggle` (Calculated, Import) — Field parameter toggling between `Late Orders (Risk = 1)` (`Actual_Late_Delivery_Risk`) and `On-Time Orders (Risk = 0)` (`Predicted_Late_Delivery_Risk`).
  - `gold_slicer_past_window` & `gold_slicer_future_window` (DirectLake) — Dynamic rolling lookback (`Months_Back`, default `6`) and forecast (`Months_Forward`, default `3`) window slicers ordered by `Sort_Order`.
  - Additional model tables referenced in `model.tmdl`: `Tooltip Geography Leve`, `gold_tooltip_axis`, `Delay Days Axis`, `Dimension Explorer Columns`, `gold_dim_date_slicer`, `Margin Filter Mode`, and `Margin Target Input`.

## Relationships (`relationships.tmdl`)
- **Star-Schema Dimension Joins:** `gold_fact_orders` connects to `gold_dim_shipping_mode` (`Shipping_Mode_Id`), `gold_dim_product` (`Product_Card_Id`), `gold_dim_geography` (`Geography_Id`), `gold_dim_date` (`Order_Date` -> `Date`), and `gold_dim_customer` (`Customer_Id`).
- **Bi-Directional ML Prediction Joins:**
  - `gold_fact_orders[Order_Id]` <-> `gold_pred_late_delivery[Order_Id]` (`bothDirections`).
  - `gold_fact_orders[Order_Item_Id]` <-> `gold_pred_operational_cost[Order_Item_Id]` (`bothDirections`).

## Measure Folders (`_measures.tmdl`)
- `01. Sales & Financials` — Order/line-item counts, historical vs. `+90D` forecasted net sales, profit/benefit, profit margin %, and financial loss metrics.
- `02. Late Delivery & ML Risk` — Historical vs. ML-predicted late counts/rates, shipping delay statistics (`Avg`, `Median`, `Min`, `Max`, `P25`, `P75`), repeat-delay analysis, scatter quadrant coloring, rolling window & SPLY/PY comparisons, and HTML KPI cards.
- `03. Operational Cost (Actual vs ML)` — Actual vs. ML/forecasted operational cost, projected loss-making items, PoP/SPLY margin & cost comparisons, dynamic category headers, typed margin threshold filter, and HTML KPI cards.
- `04. Dynamic Risk Threshold (What-If)` — Threshold-driven order risk counts (`Dynamic High-Risk Orders`).
- `05. ML Model Scorecard` — Classification confusion matrix & metrics (`Accuracy %`, `Precision %`, `Recall %`, `F1 Score %`, `OnTimeToggle` line series), regression metrics (`ML - Cost MAE ($)`, `ML - Cost Accuracy %`, `ML - Forecasted Profit Margin %`, `ML - Margin Error (pts)`, `ML - Margin Alert Flag`), model registry metrics, and HTML scorecards.
- `06. Feedback Tickets Triage` — Ticket counts by status (`Submitted`, `In Review`, `Addressed`, `Disregarded`) and HTML triage cards.
- `07. Copilot Studio Agent` — Embedded webchat iframe (`Copilot Chat Iframe`).