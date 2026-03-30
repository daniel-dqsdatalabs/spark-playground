"""
Scenario:

You're a senior data engineer (L5/L6) at a large organization.
You're building a real-time fraud detection pipeline.

Scale:
- 180K events/sec peak
- 12 TB/day ingestion
- 14-day rolling window
- SLA < 60 secs freshness
- Aggregation by used_id
- Exactly-once requirements

After 4 days in production, you notice that:
- Executors crash with OOM
- Checkpoint directory grows rapidly
- Restart takes 45 minutes
- Latency increases gradually each day
- No code changes

Core Questions:
- What Is Stored in State Store?
- Why does state grow daily?
- What does watermark actually do?
- Why is restart slow?
- Why does checkpoint explode?
- How do you make state bounded?
- How do you scale 5x safely?
- How do you ensure exactly-once semantics?

Answers:

- What Is Stored in State Store?
    - Key (user_id + window)
    - Aggregation buffers
    - Offset metadata

    It does not store raw events.
    It stores intermediate aggregation state.

    If 50M active users x 14-day windows
    State size explodes.

- Why does state grow daily?
    - Because:
        - Late data extends window
        - Watermark too relaxed
        - Sliding windows overlap
        - High cardinality keys
        - No aggressive eviction

        State grows linearly unless bounded.

- What does watermark actually do?
    - Watermark defines:
        - How late data arrive before eviction?
        - Without watermark -> state never evicts (infinite growth)
        - Incorrect watermark -> data loss risk

- Why is restart slow?
    - On restart, Spark needs to:
        - State store reload
        - Aggrefation buffer reconstruction
        - Checkpoint metadata replay

        Large checkpoint = long recovery time.

- Why does checkpoint explode?
    - Every micro-batch writes metadata
    - State updates persist incrementally
    - Many small files accumulate
    - No compaction strategy

- How do you make state bounded?
    - Aggressive watermarking
    - Reduce window size
    - Pre-aggregate before window
    - Avoid unnecessary high-cardinality keys
    - Use session window if applicable

- How do you ensure exactly-once semantics?
    - Spark ensures:
        - Offset tracking
        - Atomic commits
        - Idempotent sink writes

        Delta lake strongly recommended.

"""

from pyspark.sql import functions as F

from src.utils import get_spark_session


def main():
    """Main function to run the scenario."""

    spark = get_spark_session(
        config={
            "spark.sql.streaming.stateStore.ProviderClass": "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        }
    )

    # read streaming data
    stream_df = spark.readStream.format("delta").load("/data/delta/streaming/events")

    # apply watermark and aggregation
    aggregated_stream = (
        stream_df.withWatermark("event_timestamp", "2 days")
        .groupBy(
            F.col("user_id"), F.window(F.col("event_timestamp"), "14 days", "1 day")
        )
        .count()
    )
    # tune shuffle partitions
    spark.conf.set("spark.sql.shuffle.partitions", 200)

    # control state cleanup interval
    spark.conf.set("spark.sql.streaming.stateStore.maintenanceInterval", "60s")

    # exactly-once sink using delta
    query = (
        aggregated_stream.writeStream.format("delta")
        .option(
            "checkpointLocation",
            "/warehouse/checkpoints/fraud_pipeline",
        )
        .outputMode("append")
        .start("/warehouse/output/fraud_features")
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
