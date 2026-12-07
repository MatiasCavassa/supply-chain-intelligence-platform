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

# # Automated ML: Late Delivery Risk Classification (`nb_automl_late_delivery_risk`)
# 
# Trains a binary classification model to predict **`Late_delivery_risk`** (`1` = late delivery risk, `0` = on-time) at the order level from **`lh_supplychain_200_silver.dbo.silver_orders_for_automl`**.
# 
# > **Framing Note:** Started from a Microsoft Fabric FLAML AutoML wizard template and customized with explicit `category` feature typing, stratified train/test evaluation, MLflow model registration with a signature, a tidy metrics table (`silver_ml_model_metrics`), order-level prediction output (`silver_pred_late_delivery`), and decision-threshold tuning.

# MARKDOWN ********************

# ## 1. Imports
# Import FLAML, scikit-learn evaluation utilities, MLflow model logging helpers, and plotting/data libraries in one place.

# CELL ********************

from datetime import datetime

from flaml import AutoML
import matplotlib.pyplot as plt
import mlflow
from mlflow.models import infer_signature
import mlflow.sklearn
import pandas as pd
import seaborn as sns
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split

print("Libraries imported successfully!")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Load Data, Prepare Features & Train/Test Split
# Load `silver_orders_for_automl`, cast key categorical attributes to `category` dtype, exclude identifier/target leakage columns (`Order_Id`, `Late_delivery_risk`), and perform a stratified `80/20` train/test split.

# CELL ********************

# Load deduplicated order-level feature table from the Silver Lakehouse
df_clean = spark.table("lh_supplychain_200_silver.dbo.silver_orders_for_automl").toPandas()

# Cast categorical columns to 'category' dtype so tree-based estimators handle them natively
cat_cols = ["Shipping_Mode", "Market", "Order_Region"]
for c in cat_cols:
    if c in df_clean.columns:
        df_clean[c] = df_clean[c].astype("category")

# Separate features (X) and binary target (y), strictly excluding Order_Id and target
X = df_clean.drop(columns=["Order_Id", "Late_delivery_risk"])
y = df_clean["Late_delivery_risk"].astype(int)

# Stratified split preserves class balance across train and test sets
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y
)

print(
    f"Data ready! Training rows: {len(X_train)}, Test rows: {len(X_test)}, Features: {X.shape[1]}"
)
display(X)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Train Model with FLAML AutoML
# Disable MLflow autologging during search so only the selected winning run/model is logged cleanly, then run FLAML with a 120-second budget on Pandas in memory (`use_spark=False`).

# CELL ********************

# Prevent autologging from creating noisy runs for every intermediate trial
mlflow.autolog(disable=True)

automl = AutoML()
automl.fit(
    X_train=X_train,
    y_train=y_train,
    task="binary",
    metric="accuracy",
    time_budget=120,
    use_spark=False,
    seed=42,
    verbose=1,
)

print(f"\nTraining complete! Winning Estimator: {automl.best_estimator}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Evaluate Winning Model on Test Set
# Compute holdout classification metrics (`Accuracy`, `F1 Score`, `Precision`, `Recall`, `ROC AUC`) and check the predicted class distribution (`0` vs. `1`).

# CELL ********************

# Generate hard predictions and positive-class probabilities on the unseen test set
y_pred_test = automl.predict(X_test)
y_prob_test = automl.predict_proba(X_test)[:, 1]
winning_algo = str(automl.best_estimator)

acc_val = round(float(accuracy_score(y_test, y_pred_test)), 4)
f1_val = round(float(f1_score(y_test, y_pred_test)), 4)
prec_val = round(float(precision_score(y_test, y_pred_test)), 4)
rec_val = round(float(recall_score(y_test, y_pred_test)), 4)
auc_val = round(float(roc_auc_score(y_test, y_prob_test)), 4)

print(f"=== WINNING ESTIMATOR: {winning_algo} ===")
print(f"Test Accuracy : {acc_val}")
print(f"Test F1 Score : {f1_val}")
print(f"Test Precision: {prec_val}")
print(f"Test Recall   : {rec_val}")
print(f"Test ROC AUC  : {auc_val}")
print("\nTest Set Prediction Distribution (0 = On-Time, 1 = Late):")
print(pd.Series(y_pred_test).value_counts())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Register Model in MLflow & Persist Metrics Table
# Log and register `model_late_delivery_risk` with a schema signature and input example, then refresh `Late_delivery_risk` rows in `lh_supplychain_200_silver.dbo.silver_ml_model_metrics` for downstream reporting.

# CELL ********************

model_name = "model_late_delivery_risk"

# Infer model input/output signature from a small sample of training features
sample_input = X_train.iloc[:5]
signature = infer_signature(sample_input, automl.predict(sample_input))

mlflow.set_experiment("exp_late_delivery_risk")
with mlflow.start_run(run_name=f"winner_{winning_algo}_late_delivery") as run:
    mlflow.log_param("winning_estimator", winning_algo)
    mlflow.log_metric("test_accuracy", acc_val)
    mlflow.log_metric("test_f1", f1_val)
    mlflow.log_metric("test_roc_auc", auc_val)
    mlflow.sklearn.log_model(
        sk_model=automl,
        artifact_path="model",
        signature=signature,
        input_example=sample_input,
    )
    model_uri = f"runs:/{run.info.run_id}/model"

# Register the logged model artifact in the MLflow Model Registry
registered_model = mlflow.register_model(model_uri=model_uri, name=model_name)

# Build tidy metric records for downstream BI/semantic consumption
metrics_records = [
    {"Metric_Name": "Accuracy", "Metric_Value": acc_val},
    {"Metric_Name": "F1 Score", "Metric_Value": f1_val},
    {"Metric_Name": "Precision", "Metric_Value": prec_val},
    {"Metric_Name": "Recall", "Metric_Value": rec_val},
    {"Metric_Name": "ROC AUC", "Metric_Value": auc_val},
]

df_metrics = pd.DataFrame(metrics_records)
df_metrics["Model_Name"] = model_name
df_metrics["Target_Variable"] = "Late_delivery_risk"
df_metrics["ML_Task"] = "Binary Classification"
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

# Replace only prior rows for this target so multi-model metric tables stay clean
if spark.catalog.tableExists(metrics_table):
    spark.sql(f"DELETE FROM {metrics_table} WHERE Target_Variable = 'Late_delivery_risk'")
    spark_metrics.write.format("delta").mode("append").saveAsTable(metrics_table)
else:
    spark_metrics.write.format("delta").mode("overwrite").saveAsTable(metrics_table)

print(f"Metrics saved to '{metrics_table}'!")
display(spark.table(metrics_table))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Generate Order-Level Predictions (`silver_pred_late_delivery`)
# Score the prepared feature matrix `X`, attach `Order_Id` and actual target labels, and overwrite `lh_supplychain_200_silver.dbo.silver_pred_late_delivery` with `Order_Id` as the unique order grain.

# CELL ********************

# Score all prepared orders using the fitted AutoML model
df_clean["Predicted_Late_Delivery_Risk"] = automl.predict(X)
df_clean["Late_Risk_Probability"] = automl.predict_proba(X)[:, 1].round(4)

final_predictions = spark.createDataFrame(
    df_clean[
        [
            "Order_Id",
            "Late_delivery_risk",
            "Predicted_Late_Delivery_Risk",
            "Late_Risk_Probability",
        ]
    ].rename(columns={"Late_delivery_risk": "Actual_Late_Delivery_Risk"})
)

(
    final_predictions.write
    .mode("overwrite")
    .format("delta")
    .option("overwriteSchema", "true")
    .saveAsTable("lh_supplychain_200_silver.dbo.silver_pred_late_delivery")
)

print("Predictions saved to 'silver_pred_late_delivery' with unique key: Order_Id!")
display(final_predictions.limit(10))

print("Winning Estimator:", automl.best_estimator)
print("Best Loss / Metric:", automl.best_loss)
print("\nOverall Prediction Distribution (0 vs 1):")
display(final_predictions.groupBy("Predicted_Late_Delivery_Risk").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fig, axes = plt.subplots(1, 2, figsize=(16, 5))

# Left Plot: Confusion Matrix (axes[0])
cm = confusion_matrix(y_test, y_pred_test)
sns.heatmap(
    cm,
    annot=True,
    fmt="d",
    cmap="Blues",
    xticklabels=["Predicted On-Time (0)", "Predicted Late (1)"],
    yticklabels=["Actual On-Time (0)", "Actual Late (1)"],
    ax=axes[0],
)
axes[0].set_title(f"Confusion Matrix ({winning_algo})", fontsize=13, fontweight="bold")

# Right Plot: Top 15 Feature Importances (axes[1])
try:
    importances = automl.model.estimator.feature_importances_
    feat_imp_df = (
        pd.DataFrame({"Feature": X.columns, "Importance": importances})
        .sort_values("Importance", ascending=False)
        .head(15)
    )
    sns.barplot(
        data=feat_imp_df,
        x="Importance",
        y="Feature",
        hue="Feature",
        palette="viridis",
        legend=False,
        ax=axes[1],
    )
    axes[1].set_title("Top 15 Feature Importances", fontsize=13, fontweight="bold")
except Exception as e:
    axes[1].text(0.5, 0.5, f"Feature importance unavailable:\n{e}", ha="center", va="center")

plt.tight_layout()
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Threshold Sensitivity Analysis (`0.40` vs. Default `0.50`)
# Evaluate lowering the classification threshold from `0.50` to `0.40` on `y_prob_test` to catch more at-risk late orders (higher recall) and inspect the resulting confusion matrix and precision/accuracy trade-off.

# CELL ********************

# Lower decision threshold from 0.50 to 0.40 to capture more late deliveries
custom_threshold = 0.40
y_pred_tuned = (y_prob_test >= custom_threshold).astype(int)

print(f"--- Threshold = {custom_threshold} ---")
print(f"Accuracy : {accuracy_score(y_test, y_pred_tuned):.4f}")
print(f"Recall   : {recall_score(y_test, y_pred_tuned):.4f}")
print(f"Precision: {precision_score(y_test, y_pred_tuned):.4f}")
print("New Confusion Matrix:\n", confusion_matrix(y_test, y_pred_tuned))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
