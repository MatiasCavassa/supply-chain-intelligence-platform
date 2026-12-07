# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ea20eb47-1f44-4df4-99f1-4423194e685f",
# META       "default_lakehouse_name": "lh_supplychain_200_silver",
# META       "default_lakehouse_workspace_id": "29846b14-f761-4298-a179-490643a070c0",
# META       "known_lakehouses": [
# META         {
# META           "id": "ea20eb47-1f44-4df4-99f1-4423194e685f"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Automated ML: Derived Operational Cost Regression (`nb_automl_derived_operational_cost`)
# 
# Trains a regression model to predict **`Derived_Operational_Cost`** at the order-item level from **`lh_supplychain_200_silver.dbo.silver_supply_chain_orders`** using pre-shipment item and order attributes without accounting/profit leakage.
# 
# > **Wizard Baseline & Custom Tailoring:** Started from a Microsoft Fabric FLAML AutoML wizard baseline to inspect the structure, then customized it for this project with explicit feature selection and dtype casting, candidate-model CV logging, MLflow model registration with a signature, target-scoped write-back to `silver_ml_model_metrics`, item-level prediction/residual output (`silver_pred_operational_cost`), and diagnostic error/feature-importance charts.

# MARKDOWN ********************

# ## 1. Imports
# Import FLAML AutoML, scikit-learn regression metrics and split utilities, MLflow logging/registration helpers, and visualization/data libraries.

# CELL ********************

from datetime import datetime

from flaml import AutoML
import matplotlib.pyplot as plt
import mlflow
from mlflow.models import infer_signature
import mlflow.sklearn
import numpy as np
import pandas as pd
import seaborn as sns
from sklearn.metrics import (
    mean_absolute_error,
    mean_absolute_percentage_error,
    r2_score,
    root_mean_squared_error,
)
from sklearn.model_selection import train_test_split

print("Libraries imported successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Load Item-Level Data, Cast Feature Types & Split Train/Test
# Load `silver_supply_chain_orders`, retain pre-shipment drivers while excluding accounting/profit columns that would leak cost formulas, cast numeric and categorical dtypes cleanly, and create an `80/20` train/test split.# Train AutoML Regression Model (FLAML)

# CELL ********************

# Load item-level Silver table into a Pandas DataFrame for in-memory tree training
df_items = spark.table("lh_supplychain_200_silver.dbo.silver_supply_chain_orders").toPandas()

# Select genuine pre-shipment item drivers (strictly excluding accounting/profit formulas)
feature_cols = [
    "Order_Item_Product_Price",
    "Order_Item_Quantity",
    "Order_Item_Discount",
    "Order_Item_Discount_Rate",
    "Category_Name",
    "Department_Name",
    "Shipping_Mode",
    "Market",
    "Order_Region",
    "Customer_Segment",
    "Order_Hour",
    "Is_Afternoon_Order",
]
feature_cols = [c for c in feature_cols if c in df_items.columns]

# Cast numeric columns to float so splitters treat continuous/count drivers consistently
num_cols = [
    "Order_Item_Product_Price",
    "Order_Item_Quantity",
    "Order_Item_Discount",
    "Order_Item_Discount_Rate",
]
for c in num_cols:
    if c in df_items.columns:
        df_items[c] = df_items[c].astype(float)

# Cast categorical strings to 'category' dtype for native tree-model handling
for c in df_items[feature_cols].select_dtypes(include=["object", "string"]).columns:
    df_items[c] = df_items[c].astype("category")

X = df_items[feature_cols].copy()
y = df_items["Derived_Operational_Cost"].astype(float)

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42
)

print(
    f"Item-level data ready! Training rows: {len(X_train)}, Test rows: {len(X_test)}, Features: {len(feature_cols)}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Train Regression Model with FLAML AutoML
# Disable MLflow autologging during search, run FLAML regression across `lgbm`, `xgboost`, and `rf` with `metric="r2"` and a 120-second budget, and review best CV `R²` by algorithm.

# CELL ********************

# Disable autologging and FLAML's internal Fabric MLflow experiment call during search
mlflow.autolog(disable=True)

automl_cost = AutoML()
automl_cost.fit(
    X_train=X_train,
    y_train=y_train,
    task="regression",
    metric="r2",
    estimator_list=["lgbm", "xgboost", "rf"],
    time_budget=120,
    use_spark=False,
    mlflow_logging=False,
    seed=42,
    verbose=1,
)

print(f"\nTraining complete! Winning Estimator: {automl_cost.best_estimator}")
print("\n--- Best CV R2 Score per Algorithm Tested ---")
for algo, loss in automl_cost.best_loss_per_estimator.items():
    if loss is not None:
        print(f"{algo:<15} -> Best CV R2: {1 - loss:.4f}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Evaluate Winning Model on Test Set
# Compute out-of-sample regression metrics (`R²`, `RMSE`, `MAE`, and `MAPE`) on the unseen `20%` test set.

# CELL ********************

# Predict on held-out test set and compute regression accuracy/error metrics
y_pred_test = automl_cost.predict(X_test)
winning_algo = str(automl_cost.best_estimator)

r2_val = round(float(r2_score(y_test, y_pred_test)), 4)
rmse_val = round(float(root_mean_squared_error(y_test, y_pred_test)), 4)
mae_val = round(float(mean_absolute_error(y_test, y_pred_test)), 4)
mape_val = round(float(mean_absolute_percentage_error(y_test, y_pred_test)), 4)

print(f"=== WINNING ESTIMATOR: {winning_algo} ===")
print(f"Test R2 Score : {r2_val}")
print(f"Test RMSE ($) : {rmse_val}")
print(f"Test MAE ($)  : {mae_val}")
print(f"Test MAPE     : {mape_val}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Log Experiment, Register Model & Update Shared Metrics Table
# Log candidate CV `R²` runs and the winning model (`model_derived_operational_cost`) to `exp_derived_operational_cost`, register the model version, and refresh `Derived_Operational_Cost` rows in `silver_ml_model_metrics`.

# CELL ********************

mlflow.set_experiment("exp_derived_operational_cost")

# 1. Log comparison runs for each candidate algorithm evaluated during search
for algo_name, best_loss in automl_cost.best_loss_per_estimator.items():
    if best_loss is not None:
        with mlflow.start_run(run_name=f"candidate_{algo_name}"):
            mlflow.log_param("algorithm", algo_name)
            mlflow.log_metric("cv_r2", round(1.0 - float(best_loss), 4))

# 2. Log and register the winning estimator with signature and input example
model_name = "model_derived_operational_cost"
sample_input = X_train.iloc[:5]
signature = infer_signature(sample_input, automl_cost.predict(sample_input))

with mlflow.start_run(run_name=f"WINNER_{winning_algo}_operational_cost") as run:
    mlflow.log_param("winning_estimator", winning_algo)
    mlflow.log_metric("test_r2", r2_val)
    mlflow.log_metric("test_rmse", rmse_val)
    mlflow.log_metric("test_mae", mae_val)
    mlflow.log_metric("test_mape", mape_val)
    mlflow.sklearn.log_model(
        sk_model=automl_cost,
        artifact_path="model",
        signature=signature,
        input_example=sample_input,
    )
    model_uri = f"runs:/{run.info.run_id}/model"

registered_model = mlflow.register_model(model_uri=model_uri, name=model_name)

# 3. Write tidy regression metrics into the shared Lakehouse metrics table
metrics_records = [
    {"Metric_Name": "R2 Score", "Metric_Value": r2_val},
    {"Metric_Name": "RMSE ($)", "Metric_Value": rmse_val},
    {"Metric_Name": "MAE ($)", "Metric_Value": mae_val},
    {"Metric_Name": "MAPE", "Metric_Value": mape_val},
]

df_metrics = pd.DataFrame(metrics_records)
df_metrics["Model_Name"] = model_name
df_metrics["Target_Variable"] = "Derived_Operational_Cost"
df_metrics["ML_Task"] = "Regression"
df_metrics["Winning_Algorithm"] = winning_algo
df_metrics["Model_Version"] = str(registered_model.version)
df_metrics["Training_Timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

df_metrics = df_metrics[
    [
        "Model_Name",
        "Target_Variable",
        "ML_Task",
        "Winning_Algorithm",
        "Model_Version",
        "Metric_Name",
        "Metric_Value",
        "Training_Timestamp",
    ]
]

metrics_table = "lh_supplychain_200_silver.dbo.silver_ml_model_metrics"
spark_metrics = spark.createDataFrame(df_metrics)

if spark.catalog.tableExists(metrics_table):
    spark.sql(f"DELETE FROM {metrics_table} WHERE Target_Variable = 'Derived_Operational_Cost'")
    spark_metrics.write.format("delta").mode("append").saveAsTable(metrics_table)
else:
    spark_metrics.write.format("delta").mode("overwrite").saveAsTable(metrics_table)

print(f"Metrics appended to '{metrics_table}'!")
display(spark.table(metrics_table))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Score Operational Cost & Save `silver_pred_operational_cost`
# Generate item-level cost predictions and residual errors (`Actual - Predicted`) and overwrite `lh_supplychain_200_silver.dbo.silver_pred_operational_cost` keyed by `(Order_Id, Order_Item_Id)`.

# CELL ********************

# Score item-level operational cost and residual error (Actual - Predicted)
df_items["Predicted_Operational_Cost"] = np.round(automl_cost.predict(X), 2)
df_items["Cost_Residual_Error"] = np.round(
    df_items["Derived_Operational_Cost"] - df_items["Predicted_Operational_Cost"], 2
)

final_cost_predictions = spark.createDataFrame(
    df_items[
        [
            "Order_Id",
            "Order_Item_Id",
            "Derived_Operational_Cost",
            "Predicted_Operational_Cost",
            "Cost_Residual_Error",
        ]
    ].rename(columns={"Derived_Operational_Cost": "Actual_Operational_Cost"})
)

(
    final_cost_predictions.write
    .mode("overwrite")
    .format("delta")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_200_silver.dbo.silver_pred_operational_cost")
)

print("Saved 'silver_pred_operational_cost' keyed by (Order_Id, Order_Item_Id)!")
display(final_cost_predictions.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Diagnostic Plots: Fit, Residuals & Top Feature Importances
# Visualize sampled actual vs. predicted costs, residual error distribution on the test set, and top estimator feature importances.

# CELL ********************

fig, axes = plt.subplots(1, 3, figsize=(20, 5))

# 1. Left Plot: Actual vs. Predicted Scatter (Sampled up to 3,000 points for crisp rendering)
sample_idx = np.random.choice(len(y_test), size=min(3000, len(y_test)), replace=False)
y_test_sample = y_test.iloc[sample_idx]
y_pred_sample = y_pred_test[sample_idx]

sns.scatterplot(x=y_test_sample, y=y_pred_sample, alpha=0.35, color="teal", ax=axes[0])
max_val = max(y_test_sample.max(), y_pred_sample.max())
min_val = min(y_test_sample.min(), y_pred_sample.min())
axes[0].plot([min_val, max_val], [min_val, max_val], "r--", lw=2, label="Perfect Prediction (y = x)")
axes[0].set_title(
    f"Actual vs. Predicted Cost\n({winning_algo} | R² = {r2_val})",
    fontsize=12,
    fontweight="bold",
)
axes[0].set_xlabel("Actual Operational Cost ($)")
axes[0].set_ylabel("Predicted Operational Cost ($)")
axes[0].legend()

# 2. Middle Plot: Residual Error Distribution (Actual - Predicted)
residuals = y_test - y_pred_test
sns.histplot(residuals, bins=50, kde=True, color="slateblue", ax=axes[1])
axes[1].axvline(0, color="red", linestyle="--", lw=2, label="Zero Error ($0)")
axes[1].set_title(
    f"Residual Error Distribution\n(MAE = ${mae_val} | RMSE = ${rmse_val})",
    fontsize=12,
    fontweight="bold",
)
axes[1].set_xlabel("Prediction Error: Actual - Predicted ($)")
axes[1].set_ylabel("Order Item Count")
axes[1].legend()

# 3. Right Plot: Top Feature Importances (safe against encoded feature length differences)
try:
    estimator = automl_cost.model.estimator
    importances = np.asarray(estimator.feature_importances_)

    # Prefer estimator-provided feature names if available; otherwise match length safely
    if hasattr(estimator, "feature_names_in_") and len(estimator.feature_names_in_) == len(importances):
        feat_names = list(estimator.feature_names_in_)
    elif hasattr(automl_cost, "feature_names_in_") and len(automl_cost.feature_names_in_) == len(importances):
        feat_names = list(automl_cost.feature_names_in_)
    elif len(importances) == len(X.columns):
        feat_names = list(X.columns)
    else:
        feat_names = [f"Feature_{i}" for i in range(len(importances))]

    feat_imp_df = (
        pd.DataFrame({"Feature": feat_names, "Importance": importances})
        .sort_values("Importance", ascending=False)
        .head(12)
    )
    sns.barplot(
        data=feat_imp_df,
        x="Importance",
        y="Feature",
        hue="Feature",
        palette="magma",
        legend=False,
        ax=axes[2],
    )
    axes[2].set_title(
        f"Top Feature Importances\n({winning_algo})",
        fontsize=12,
        fontweight="bold",
    )
    axes[2].set_xlabel("Importance")
    axes[2].set_ylabel("")
except Exception as e:
    axes[2].text(0.5, 0.5, f"Feature importance unavailable:\n{e}", ha="center", va="center")

plt.tight_layout()
plt.show()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
