"""
Scenario:

You're a Senior Data Engineer at a global e-commerce company.

Daily Pipeline:

- 5TB clickstream data
- 1.5B rows
- Incremental ingestion
_ Deduplication required
- Late-Arriving events
- Join with product metadata
- Compute session-level metrics
- SLA: 60 minutes
- Output must BI + ML feature store

After traffic spike:

- Runtime increases 2.5x
- Duplicate counts inconsistents
- Incremental job reprocesses too much data
- Some sessions missing in downstream model
- Small file explosion in output

No logic change.

Input Datasets:


events(event_id string,user_id string,product_id string,event_type string,event_time timestamp,ingestion_time timestamp,session_id string,device string)

products(product_id string,category string,price double,is_active boolean,last_updated timestamp)

Expected Output:

session_metrics(session_id string,user_id string,session_start timestamp,session_end timestamp,total_events long,total_clicks long,total_value double,category_diversity int,event_date date)


🎯 Questions:

1 - How do you design idempotent incremental ingestion?

Use ingestion_time watermark + Delta MERGE

Only process data greater than last_processed_ts.
Avoid reprocessing historical data
Use MERGE to avoid duplicates on reruns.

Core Idea:
Incremental logic must be deterministic.

2 - How do you deduplicate late-arriving events safely?

Use window partitioned by event_id ordering by ingestion_time DESC
Keep latest record only

Why?

Late events may arrive after earlier versions.
We want the most recent ingestion state.

3 - How do you watermark batch processing?

Even in batch:
    - Track max(ingestion_time) processed
    - Store it externally (metadata table)
    - Use it as next filter boundary.

Watermark = boundary of trust.

4 - How do you avoid full reprocessing daily?

Never filter by event_time
Filter by ingestion_time

Event time can be late.
Ingestion time reflects arrival order.

Combine with Delta MERGE to avoid overwrites.

5 - How do you optimize joins at 5TB scale?

    - Broadcast small dimension tables
    - Enable AQE
    - Use column pruning before join
    - Avoid wide transformations before join

Join optimization is memory optimization.

6 - How do you control small file explosion?

    - Repartition by partition key
    - Use maxRecordsPerFile
    - Avoid excessive parallelism
    - Run compaction (OPTIMIZE in Delta)

Small files = metadata overhead + slow scans

7 - How do you detect skew dynamically?

Group by key and check distribution.
Identify heavy hitters.
Salt only skewed keys.

Do not blindly salt everything.

8 - How do you enforce schema evolution safely?

Enable mergeSchema in Delta.
Use append mode with autoMerge.

Do not overwrite blindly.
Allow controlled column addition.

Schema evolution must not break downstream consumers.

9 - How do you build session metrics efficiently?

    - Reduce columns before aggregation
    - Avoid unnecessary shuffle
    - Pre-filter dimension data
    - Aggregate after join only required columns

    Less data -> less shuffle -> less spill

10 -How do you design output for BI + ML reuse?

    - partition by event_date
    - Maintain deterministic schema.
    - Avoid overwriting historical partitions.
    - Use Delta versioning for reproducibility.

    BI needs partition pruning.
    ML needs stable features + history

    Design once. Server many consumers.

"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window  # ignore

from src.utils import get_spark_session


def main():
    """Main function to run the scenario."""

    spark = get_spark_session(
        config={
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.shuffle.partitions": 4000,
        }
    )

    # -----------------------------------
    # 1. watermark-based incremental load
    # -----------------------------------

    last_processed_ts = "2026-01-01 00:00:00"

    events = spark.read.parquet("path/to/events").filter(
        F.col("ingestion_time") > F.lit(last_processed_ts)
    )

    products = spark.read.parquet("path/to/products")

    # ----------------------------------------------
    # 2. Deduplicate using window (Late Events Safe)
    # ----------------------------------------------

    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("ingestion_time").desc()
    )

    events_dedup = (
        events.withColumn("rn", F.row_number().over(dedup_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # ------------------------------------------
    # 3 Optimize Join (Broadcast Small Dimension)
    # ------------------------------------------

    events_joined = events_dedup.join(
        F.broadcast(products.filter(F.col("is_active"))), "product_id", "left"
    )

    # -------------------------------------------
    # 4. Session-Level Aggregation
    # -------------------------------------------

    session_window = Window.partitionBy("session_id").orderBy("event_time")

    session_metrics = events_joined.groupBy("session_id", "user_id").agg(
        F.min("event_time").alias("session_start"),
        F.max("event_time").alias("session_end"),
        F.count("*").alias("total_events"),
        F.sum(F.when(F.col("event_type") == "click", 1).otherwise(0)).alias(
            "total_clicks"
        ),
        F.sum("price").alias("total_value"),
        F.countDistinct("category").alias("category_diversity"),
    )

    # -------------------------------------------
    # 5. Partition by Event Date
    # -------------------------------------------

    final_df = session_metrics.withColumn("event_date", F.to_date("session_start"))

    # -------------------------------------------
    # 6. Detect Skew Programmatically
    # -------------------------------------------

    skew_check = events_dedup.groupBy("user_id").count().orderBy(F.desc("count"))
    skew_check.show(10)

    # -------------------------------------------
    # 7. Small File Control
    # -------------------------------------------

    optimized_output = final_df.repartition("event_date")

    optimized_output.write.mode("overwrite").option(
        "maxRecordsPerFile", 5000
    ).partitionBy("event_date").parquet("path/to/session_metrics")

    # -------------------------------------------
    # 8. Schema Evolution Safe Write (Delta)
    # -------------------------------------------

    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    final_df.write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).partitionBy("event_date").save("path/to/delta/session_metrics")

    # -------------------------------------------
    # 9. Efficient Session Metric (Optimized Agg)
    # -------------------------------------------

    # reduce dataset before heavy aggregation to minimize shuffle size
    reduced_events = events_joined.select(
        "session_id",
        "user_id",
        "event_time",
        "event_type",
        "price",
        "category",
    )

    session_metrics = reduced_events.groupBy("session_id", "user_id").agg(
        F.min("event_time").alias("session_start"),
        F.max("event_time").alias("session_end"),
        F.count("*").alias("total_events"),
        F.sum(F.when(F.col("event_type") == "click", 1).otherwise(0)).alias(
            "total_clicks"
        ),
        F.sum("price").alias("total_value"),
        F.countDistinct("category").alias("category_diversity"),
    )

    # ------------------------------------------
    # 10. Output Design for BI + ML Reuse
    # ------------------------------------------

    final_df = session_metrics.withColumn("event_date", F.to_date("session_start"))

    # Write partitioned output for BI query pruning
    final_df.write.format("delta").mode("overwrite").partitionBy("event_date").save(
        "path/to/delta/session_metrics"
    )

    # Optional: Optimize layout for analytics (Databricks)
    # spark.sql("OPTIMIZE delta.`path/to/delta/session_metrics` ZORDER BY (user_id, session_id)")


if __name__ == "__main__":
    main()
