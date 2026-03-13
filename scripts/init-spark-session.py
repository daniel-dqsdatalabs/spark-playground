"""
Spark Session Initialization Script for Unity Catalog, Delta Lake, and Iceberg
"""

from pyspark.sql import SparkSession


def create_spark_session(app_name="DataLakehouse", enable_hive=False):
    """
    Create an optimized Spark session with Unity Catalog, Delta Lake, and Iceberg support.

    Args:
        app_name: Name of the Spark application
        enable_hive: Whether to enable Hive support

    Returns:
        SparkSession configured with all catalogs
    """
    builder = SparkSession.builder \
        .appName(app_name) \
        .master("spark://spark-master:7077") \
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension,"
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtension") \
        .config("spark.sql.catalog.unity", "io.unitycatalog.spark.UCSingleCatalog") \
        .config("spark.sql.catalog.unity.uri", "http://unity-catalog:8080") \
        .config("spark.sql.catalog.unity.token", "not_used") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.iceberg.type", "hadoop") \
        .config("spark.sql.catalog.iceberg.warehouse", "/data/warehouse/iceberg") \
        .config("spark.sql.defaultCatalog", "unity") \
        .config("spark.sql.warehouse.dir", "/data/warehouse") \
        .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true") \
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true") \
        .config("spark.databricks.delta.optimizeWrite.enabled", "true") \
        .config("spark.databricks.delta.autoCompact.enabled", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")

    if enable_hive:
        builder = builder.enableHiveSupport()

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    return spark


def show_catalogs_info(spark):
    """Display information about configured catalogs."""
    print("\n" + "="*80)
    print("CONFIGURED CATALOGS")
    print("="*80)

    catalogs = spark.sql("SHOW CATALOGS").collect()
    for catalog in catalogs:
        catalog_name = catalog[0]
        print(f"\n📁 Catalog: {catalog_name}")

        try:
            spark.sql(f"USE CATALOG {catalog_name}")
            schemas = spark.sql("SHOW SCHEMAS").collect()
            for schema in schemas:
                print(f"  └─ Schema: {schema[0]}")
        except Exception as e:
            print(f"  └─ Error listing schemas: {str(e)}")

    print("\n" + "="*80)


if __name__ == "__main__":
    spark = create_spark_session()
    show_catalogs_info(spark)

    print("\nSpark session created successfully!")
    print(f"Spark UI: http://localhost:4040")
    print(f"Unity Catalog UI: http://localhost:3000")
    print(f"Default Catalog: {spark.conf.get('spark.sql.defaultCatalog')}")
