"""

Scenario:

You're a Senior Data Engineer at a global ride-sharing company.

You receive ~500GB of trip data daily in parquet format.

Schema:

    - trip_id (string)
    - driver_id (string)
    - city (string)
    - fare_amount (double)
    - trip_distance (double)
    - trip_timestamp (timestamp)

Business Requirements:

    1. Identify the Top 3 drivers per city per day based on total fare.
    2. Data may arrive late and may contain duplicate records.
    3. Some cities generate 10x more data than others (data skew).
    4. Output must support fast downstream analytical queries.
    5. The solution must scale reliably as data grows.

How would you implement this in PySpark?

"""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils import get_spark_session


def main():
    """Main function to run the scenario."""

    spark = get_spark_session()

    df = spark.read.parquet("path/to/trip_data/")

    df_dedup = df.dropDuplicates(["trip_id"])

    df_with_date = df_dedup.withColumn(
        "trip_date",
        F.to_date("trip_timestamp"),
    )

    # aggregate total fare per driver, city and day
    driver_daily = df_with_date.groupBy("city", "trip_date", "driver_id").agg(
        F.sum("fare_amount").alias("total_fare")
    )

    # rank drivers per city and day
    window_spec = Window.partitionBy("city", "trip_date").orderBy(
        F.col("total_fare").desc()
    )

    ranked_drivers = driver_daily.withColumn("rank", F.row_number().over(window_spec))

    # filter top 3
    top_drivers = ranked_drivers.filter(F.col("rank") <= 3)

    top_drivers.repartition("trip_date").write.mode("overwrite").partitionBy(
        "trip_date"
    ).parquet("path/to/output/")


if __name__ == "__main__":
    main()
