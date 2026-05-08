"""
NYC Taxi exploration — three deployment modes side by side.
Flip MODE to see what each setup looks like. Only "local" actually runs today.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, avg, count, try_divide

# =============================================================================
# MODE: pick one. All three produce an identical SparkSession + DataFrame —
# the difference is *where Spark runs* and *where the data lives*.
# =============================================================================
MODE = "local"  # "local" | "s3" | "cluster"


# ---- MODE 1: LOCAL ----------------------------------------------------------
# Spark runs in one JVM on your laptop.
# Data lives on your local disk (curl'd from CloudFront).
if MODE == "local":
    spark = (
        SparkSession.builder
        .appName("nyc-taxi-local")
        .master("local[*]")               # use all cores as in-process executors
        .getOrCreate()
    )
    DATA_PATH = "data/yellow_2024_01.parquet"


# ---- MODE 2: S3 STREAMING (still local Spark, remote data) ------------------
# Spark still runs on your laptop, but the bytes stream from S3 over the
# network into your JVM heap as the query executes. This is the architecture
# you'd use to develop locally against real prod data.
#
# What's new:
#   - hadoop-aws jar so Spark speaks the s3a:// protocol
#   - aws-java-sdk-bundle so it can authenticate
#   - AnonymousAWSCredentialsProvider for public buckets (no AWS account needed)
#   - For private buckets, you'd swap in DefaultAWSCredentialsProviderChain and
#     have AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY in your env
elif MODE == "s3":
    spark = (
        SparkSession.builder
        .appName("nyc-taxi-s3")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
        )
        .getOrCreate()
    )
    # Example public bucket path — swap for whichever public dataset you find.
    # The original NYC TLC s3://nyc-tlc/... is no longer public; CloudFront only.
    DATA_PATH = "s3a://some-public-bucket/path/to/file.parquet"


# ---- MODE 3: REAL CLUSTER ---------------------------------------------------
# Spark runs across many JVMs on a remote cluster. You'd typically not even
# build the SparkSession with a hardcoded master here — `spark-submit` injects
# it from CLI flags. Code shown for reference. Pick the cluster manager you
# actually have.
elif MODE == "cluster":
    spark = (
        SparkSession.builder
        .appName("nyc-taxi-prod")

        # ONE of these — depending on what cluster manager your org runs:
        # .master("spark://cluster-head:7077")            # Spark Standalone
        # .master("yarn")                                  # Hadoop YARN (EMR, on-prem)
        # .master("k8s://https://kube-api.example.com")    # Kubernetes
        # (Databricks / EMR Serverless / Glue manage this for you — no .master() needed)

        # Resource sizing per executor — these are the knobs you'd actually tune
        .config("spark.executor.instances", "10")
        .config("spark.executor.cores", "4")
        .config("spark.executor.memory", "8g")
        .config("spark.driver.memory", "4g")        

        # Cloud creds usually come from instance role / workload identity,
        # not hardcoded. So no credentials provider here.
        .getOrCreate()
    )
    # Real prod paths usually point at a partitioned dataset, not one file.
    # Spark reads all the year=2024/month=01/*.parquet files in parallel.
    DATA_PATH = "s3a://prod-bucket/nyc-taxi/year=2024/month=01/"


# =============================================================================
# From here down, the code is IDENTICAL across all three modes.
# That's the whole point — Spark abstracts "where this runs" away from
# "what you compute". Same DataFrame API, same query plan.
# =============================================================================

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(DATA_PATH)

print("\n--- schema ---")
df.printSchema()

print(f"\nrow count: {df.count():,}")

print("\n--- first 5 rows ---")
df.show(5, truncate=False)

print("\n--- avg fare + tip% by pickup hour ---")
(
    df.withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))
      .groupBy("pickup_hour")
      .agg(
          count("*").alias("trips"),
          avg("fare_amount").alias("avg_fare"),
          avg(try_divide(col("tip_amount"), col("fare_amount")) * 100).alias("avg_tip_pct"),
      )
      .orderBy("pickup_hour")
      .show(24)
)

input("\npress enter to quit and kill the UI (http://localhost:4040)...")
spark.stop()
