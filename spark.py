import marimo

__generated_with = "0.21.1"
app = marimo.App(width="medium")


@app.cell
def _():
    import sys 
    import os 

    from pyspark import pipelines as dp
    from pyspark.sql import DataFrame

    from src.utils import get_logger
    from src.utils import get_spark_session


    return (get_spark_session,)


@app.cell
def _(get_spark_session):
    spark = get_spark_session()
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

    return (spark,)


@app.cell
def _(spark):
    spark.conf.getAll
    return


@app.cell
def _(spark):
    catalogs = spark.sql("SHOW CATALOGS").collect()
    for catalog in catalogs:
        catalog_name = catalog[0]
        print(f"\n📁 Catalog: {catalog_name}")
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()
