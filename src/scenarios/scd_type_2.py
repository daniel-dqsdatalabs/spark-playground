from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.dataframe import DataFrame

from src.utils import get_spark_session


def create_hash_column(df: DataFrame) -> DataFrame:
    """
    Add a column combining diverse columns as a hash code
    """
    return df.withColumn(
        "hash",
        F.sha2(
            F.concat_ws(
                "||",
                F.col("product_name"),
                F.col("category"),
                F.col("price"),
                F.col("status"),
            ),
            256,
        ),
    )


def main():
    """Main function to run the scenario."""

    spark = get_spark_session()
    updates = spark.read.parquet("data/product_updates/")
    dim_cur = DeltaTable.forPath(spark, "/delta/product_dim").toDF()  # current

    # apply the create_hash_column function
    updates = updates.transform(create_hash_column)
    dim_cur = dim_cur.transform(create_hash_column)

    changed = (
        updates.alias("u")
        .join(dim_cur.alias("d"), "product_id")
        .filter(F.col("u.hash") != F.col("d.hash"))
    )

    # merge changes
    dim_cur.alias("t").merge(
        changed.alias("s"),
        "t.product_id = s.product_id AND t.is_current = true",
    ).whenMatchedUpdate(
        set={
            "effective_to": "updated_at",
            "is_current": "false",
        }
    ).whenNotMatchedInsert(
        set={
            "product_id": "s.product_id",
            "product_name": "s.product_name",
            "category": "s.category",
            "price": "s.price",
            "status": "s.status",
            "effective_from": "s.effective_from",
            "effective_to": "s.effective_to",
            "is_current": "true",
        }
    ).execute()


if __name__ == "__main__":
    main()
