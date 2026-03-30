"""
You notice that one partition is working 30x harder than the rest - that's how jobs collapse. 

You cluster looks healthy. 
CPU is fine. 
Memory is fine. 

Yet one task keeps running. 

Stage stuck at 99%. 

This is how data skew kills distributed systems.

Scenario:

You're a Senior Data Enginner at a global e-commerce company. 

- 4TB fact table 
- 22GB dimension table 
- Join on user_id
- Aggregation after join 
- SLA: 40 minutes

After one week: 

- Runtime jumps 28 min -> 2 hours 
- Few tasks run 30x longer 
- Shuffle spill spikes 
- High GC 
- No code changes  

Questions:

- Why are only a few tasks slow?
- What is happening inside shuffle?
- Did Spark change join strategy?
- How do you prove skew?
- How do you fix it safely?
- How do you prevent recurrence?

Answers:

- Why are only a few tasks slow?
    Because partition sizes are uneven. 
    
    Spark distributes data by hash (user_id).
    If some user_ids dominate volume -> one partition becomes huge. 
    
    That task:
        - Processes more data
        - Spills more 
        - Runs longer 
        
    Parallel system becomes partially serialized. 
    
    
- What is happening inside shuffle?
    - During SortMergeJoin:
        - Map side writes shuffle files  
        - Data hashed into partitions 
        - Reducers fetch relevant partitions
        - Sorting happens in memory 
        
        If one partition is massive -> spill -> disk I/O -> GC pressure -> slowdown
        
        Inspect Plan:
            fact_df.join(dim_df, "user_id").explain("extended")
            
            Look for:
                - SortMergeJoin + Exchange operators 


- Did Spark change join strategy?
    
    Possibily.
    
    If dimension table grew beyond broadcast threshold, 
    Spark switches from BroadcastHashJoin -> SortMergeJoin.
    
    Check Threshold:
        - spark.conf.get("spark.sql.autoBroadcastJoinThreshold")

    Force broadcast (if safe):
    
        from pyspark.sql.functions import broadcast 
        
        fact_df.join(broadcast(dim_df), "user_id")

- How do you prove skew?

    Measure key distribution. 
    
    from pyspark.sql.functions import desc 
    
    fact_df.group_by("user_id").count().orderBy(desc("count")).show(20)
    
    If top keys dominate -> skew confirmed
    
    Also inspect Spark UI:
        Uneven task durations = skew symptom


- How do you fix it safely?

    - Option A: Enable AQE
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        
    - Option B: Salting
    
        from pyspark.sql.functions import rand, lit
        
        salted_fact = fact_df_withColumn("salt", (rand()*10).cast("int"))
        salted_dim = dim_df.withColumn("salt", lit(0))
        salted_fact.join(salted_dim, ["user_id", "salt"])
        
    - Option C: Pre-aggregate before join
        

- How do you prevent recurrence?
    - Monitor skew metrics in production 
    - Track top key distribution 
    - Partition based on composite keys 
    - Tune shuffle partitions properly 
    
    spark.conf.set("spark.sql.shuffle.partitions", 4000)
    
    Partition Math:
        - Shuffle size + 256MB ≈ partition count 

    Skew prevention is architectural, not reactive.

""""


from pyspark.sql import functions as F

from src.utils import get_spark_session


def main():
    """Main function to run the scenario."""

    spark = get_spark_session(
        config={
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
        }
    )

    fact_df = spark.read.parquet("path/to/fact_table")
    dim_df = spark.read.parquet("path/to/dim_table")
    
    # 1. detect skew 
    skew_df = (
        fact_df
        .groupBy("user_id")
        .count()
        .orderBy(F.desc("count"))
    )
    skew_df.show(20)
    
    # 2. inspect physical plan
    fact_df.join(dim_df, "user_id").explain("extended")
    
    # 3. check/adjust broadcast threshold
    print("current broadcast threshold:",
        spark.conf.get("spark.sql.autoBroadcasJoinThreshold")
    )
    
    spark.conf.set(
        "spark.sql.autoBroadcastJoinThreshold", 
        100 * 1024 * 1024  # 100MB
    )
    
    # force broadcast join (if safe)
    optimized_join = fact_df.join(
        F.broadcast(dim_df),
        "user_id"
    )
    
    # 4. enable adaptive query execution (AQE)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    
    # 5. salting technique for heavy keys
    salted_fact = fact_df.withColumn(
        "salt",
        (F.rand()* 10).cast("int")
    )
    salted_dim = dim_df.withColumn(
        "salt", 
        F.lit(0)
    )
    salted_join = salted_fact.join(
        salted_dim, 
        ["user_id", "salt"]
    )
    
    # 6. tune shuffle partitions
    spark.conf.set("spark.sql.shuffle.partitions", 4000)
    
    # 7. write optimized output
    optimized_join.repartition("event_date") \
        .write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet("path/to/output")
    
    
    
    
    

if __name__ == "__main__":
    main()
