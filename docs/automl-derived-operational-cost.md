# Automated ML: Derived Operational Cost (`nb_automl_derived_operational_cost`)

## What This Step Is About
This notebook trains and evaluates a regression model for `Derived_Operational_Cost` at the order-item level using FLAML AutoML on `lh_supplychain_200_silver.dbo.silver_supply_chain_orders`:
- **Wizard Baseline & Custom Tailoring:** Initially started from a Fabric low-code AutoML wizard structure to inspect the baseline flow, then customized with pre-shipment feature selection (excluding accounting/profit columns to avoid leakage), explicit numeric/category dtype casting, candidate algorithm CV logging, MLflow model registration (`model_derived_operational_cost`), target-scoped updates to `silver_ml_model_metrics`, item-level prediction/residual output (`silver_pred_operational_cost`), and diagnostic plots.
- **Evaluation & Outputs:** Evaluates `R²`, `RMSE`, `MAE`, and `MAPE` on an `80/20` holdout split and writes item-level predictions and residuals keyed by `(Order_Id, Order_Item_Id)`.

## Pipeline & FinOps Notes
- **Focused Estimator Search & Time Budget:** Restricts search to `lgbm`, `xgboost`, and `rf` with `time_budget=120` seconds and `mlflow.autolog(disable=True)` to control compute runtime and keep MLflow runs organized.
- **Target-Scoped Metric Refresh:** Deletes and re-appends only `Target_Variable = 'Derived_Operational_Cost'` rows in `silver_ml_model_metrics` so classification and regression metrics coexist cleanly in one table.