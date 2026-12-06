# Gold Star Schema & Reporting Slicers (`nb_gold_star_schema`)

## What This Step Is About
This notebook materializes the Gold dimensional model and slicer tables in `lh_supplychain_300_gold` from `lh_supplychain_200_silver.dbo.silver_supply_chain_orders`:
- **Core Dimensions:** Builds `gold_dim_shipping_mode`, `gold_dim_product`, `gold_dim_customer`, and `gold_dim_geography` (enriching city/country/state combinations with coordinates via Babel and Geonames two-tier matching), plus `gold_tooltip_axis` for multi-level geographic drill-down/tooltips.
- **Fact Table & Fan-Out Guard:** Builds `gold_fact_orders` at the `(Order_Id, Order_Item_Id)` grain with foreign keys to `Shipping_Mode_Id` and `Geography_Id`, asserting exact row-count parity against Silver to prevent join fan-out.
- **90-Day Calendar & Slicers:** Extends `gold_dim_date` 90 days beyond the latest observed order/shipping date (`Is_Future_Forecast_Horizon`) and creates disconnected slicer tables (`gold_dim_date_slicer`, `gold_slicer_past_window`, `gold_slicer_future_window`).

## Data Quality & Modeling Notes
- **Null-Safe Multi-Column Geo Join:** Uses `eqNullSafe` across geographic attribute columns when attaching `Geography_Id` so missing/null attributes do not silently drop valid rows.
- **Explicit Row-Count Assertion:** Fails fast if `fact_orders.count() != df_silver.count()`, catching any duplicate dimension keys before writing Gold tables.