# 90-Day Forward Demand Simulation & Scoring (`nb_gold_future_simulation_scoring`)

## What This Step Is About
This notebook simulates forward orders and line items across a rolling ~3-month window (~90 days) after the latest historical order date, scores both registered MLflow models, and updates Gold reporting tables in `lh_supplychain_300_gold`:
- **Empirical Demand & Basket Simulation:** Learns historical daily order volume, customer-geography combinations, shipping mode probabilities, basket sizes, and conditioned `(Product, Price, Quantity, Discount_Rate)` behavior from Silver orders (with resilient fallback guards if `Is_Valid_Delivery_Order` returns zero rows), then computes exact gross sales, discount, and net item sales identities.
- **Dual-Model Scoring:** Scores item-level operational cost (`model_derived_operational_cost`) to derive projected benefit and profit ratio, and scores order-level late delivery risk (`model_late_delivery_risk`) using `Has_Cat_*` multi-category flags aligned to the training feature schema.
- **Idempotent Gold Publishing:** Deletes prior `Future_Forecast` rows before appending fresh simulations to `gold_fact_orders`, `gold_pred_late_delivery`, and `gold_pred_operational_cost`, and promotes the latest metrics per `Target_Variable` into `gold_ml_model_metrics`.

## Pipeline & Data Integrity Notes
- **Empty-Pool & Fallback Guards:** Validates non-empty empirical sampling pools before calling `np.random.Generator.choice`, falling back cleanly across Silver/Gold tables if needed.
- **Safe Schema Alignment & Clean Reruns:** `align_to_table_schema` casts and projects simulated columns to match target Delta table schemas, and clearing `Data_Split = 'Future_Forecast'` prior to append makes repeated forecast runs idempotent.