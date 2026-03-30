"""
Can your Spark job recompute 5TB of revenue twice and return the exact same number?

If not, you're not production-ready.

Scenario:

You're a Senior Data Engineer at a global marketplace.

You must build a daily revenue reconciliation pipeline.

Scale:

- 5TB transactions per day
- 200M users
- Multi-currency
- Partial refunds
- Late events up to 3 days
- Exactly-once requirement
- SLA: 60 minutes

You receive data from 3 independent systems:

1 - orders
2 - payments
3 - refunds

Each system can arrive late or out of order.

Input DataSets:

    - orders(
        order_id string, user_id string, product_id string, amount double, currency string, order_time timestamp, ingestion_time timestamp
    )
    - payments(
        payment_id string, order_id string, paid_amount double, payment_status string, payment_time timestamp, ingestion_time timestamp
    )
    - refunds(
        refund_id string, order_id string, refund_amount double, refund_time timestamp, ingestion_time timestamp
    )

Requirements
------------

Produce:

    daily_revenue(
        order_date date, total_orders bigint, gross_revenue double, refund_amount double, net_revenue double, mismatch_count bigint
    )

Rules:

- Only successfully paid orders count
- Partial refunds reduce net revenue
- Detect payment mismatches
- Idempotent reprocessing
- Handle late data
- Avoid double counting

Questions:

- How do you deduplicate late-arriving data safely?
- How do you prevent double counting during retries?
- How do you compute net revenue correctly with partial refunds?
- How do you detect reconciliation mismatches?
- How do you design incremental processing?
- How do you normalize multi-current aggregations?
- How do you optimize large joins at 5TB scale?
- How do you guarantee exactly-once semantics?
- How do you make the pipeline safely re-runable?
- How do you valite financial correctness before publishing?
"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils import get_spark_session


def main():
    """Main function to run the scenario."""

    spark = get_spark_session(
        config={
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.shuffle.partitions": 5000,
        }
    )

    # -----------------------------------
    # 1. watermark-based incremental load
    # -----------------------------------

    watermarks_ts = "2026-02-01 00:00:00"

    orders = spark.read.parquet("path/orders").filter(
        F.col("ingestion_time") > F.lit(watermarks_ts)
    )

    payments = spark.read.parquet("path/payments").filter(
        F.col("ingestion_time") > F.lit(watermarks_ts)
    )

    refunds = spark.read.parquet("path/refunds").filter(
        F.col("ingestion_time") > F.lit(watermarks_ts)
    )

    # -------------------------------------
    # 2. deduplicate using latest ingestion
    # -------------------------------------

    over_window = Window.partitionBy("order_id").orderBy(F.col("ingestion_time").desc())

    orders_dedup = (
        orders.withColumn("rn", F.row_number().over(over_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    payments_dedup = (
        payments.withColumn("rn", F.row_number().over(over_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # -----------------------------
    # 3. filter succesfull payments
    # -----------------------------

    payments_success = payments_dedup.filter(F.col("payment_status") == "SUCCESS")

    # ------------------------------
    # 4. aggregate refunds per order
    # ------------------------------

    refunds_agg = refunds.groupBy("order_id").agg(
        F.sum("refund_amount").alias("total_refund")
    )

    # -------------------------
    # 5. join orders + payments
    # -------------------------

    orders_paid = orders_dedup.join(payments_success, "order_id", "inner")

    # -------------------
    # 6. join refunds
    # -------------------

    orders_full = orders_paid.join(refunds_agg, "order_id", "left").fillna(
        {"total_refund": 0}
    )

    # -----------------------------
    # 7. currency normalization
    # -----------------------------

    fx_rates = spark.read.parquet("path/fx_rates")
    orders_fs = orders_full.join(F.broadcast(fx_rates), "currency")

    orders_normalized = orders_fs.withColumn(
        "amount_usd", F.col("amount") * F.col("fx_rate")
    ).withColumn("refund_usd", F.col("total_refund") * F.col("fx_rate"))

    # ------------------------------
    # 8. compute revenue metrics
    # ------------------------------

    orders_final = orders_normalized.withColumn("order_date", F.to_date("order_time"))

    daily_revenue = (
        orders_final.groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("amount_usd").alias("gross_revenue"),
            F.sum("refund_usd").alias("refund_amount"),
        )
        .withColumn("net_revenue", F.col("gross_revenue") - F.col("refund_amount"))
    )

    # -------------------------------------
    # 9. detect reconciliation mismatches
    # -------------------------------------

    mismatch_df = orders_final.filter(
        F.abs(F.col("paid_amount") - F.col("amount_usd")) > 0.01
    )

    mismatch_daily = mismatch_df.groupBy("order_date").agg(
        F.count("*").alias("mismatch_count")
    )

    daily_revenue_final = daily_revenue.join(
        mismatch_daily, "order_date", "left"
    ).fillna({"mismatch_count": 0})

    # ------------------------------
    # 10. write idempotent output
    # ------------------------------

    daily_revenue_final.repartition("order_date").write.mode("overwrite").partitionBy(
        "order_date"
    ).parquet("path/to/output/daily_revenue")


if __name__ == "__main__":
    main()
