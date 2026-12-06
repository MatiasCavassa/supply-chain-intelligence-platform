# Automated ML: Late Delivery Risk (`automl_late_delivery_risk`)

## What This Step Is About
This notebook trains and evaluates a binary classification model for `Late_delivery_risk` using FLAML AutoML on the order-level feature table (`lh_supplychain_200_silver.dbo.silver_orders_for_automl`):
- **Customizations Over Wizard Boilerplate:** Starts from a Fabric low-code AutoML template and adds explicit `category` dtype casting, a stratified `80/20` train/test split excluding `Order_Id` and target columns, MLflow signature logging and model registration (`model_late_delivery_risk`), target-scoped updates to `silver_ml_model_metrics`, order-level prediction output (`silver_pred_late_delivery`), and probability threshold tuning (`0.40`).
- **Operational Trade-Offs:** Optimizes search with FLAML (`time_budget=120`, `use_spark=False` on in-memory Pandas) and explores lowering the decision threshold (`0.40`) when catching late deliveries (recall) is prioritized over strict `0.50` threshold precision.

## Pipeline & FinOps Notes
- **Bounded Search Budget:** A fixed `time_budget=120` seconds with `mlflow.autolog(disable=True)` keeps training time predictable and avoids cluttering MLflow with every trial run.
- **Target-Scoped Metric Refresh:** Deletes and re-appends only `Target_Variable = 'Late_delivery_risk'` rows in `silver_ml_model_metrics` so multiple models can coexist in the same metrics table without wiping unrelated targets.