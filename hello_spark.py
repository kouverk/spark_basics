from pyspark.sql import SparkSession
from pyspark.sql.functions import col, upper

spark = (
    SparkSession.builders
    .appName("hello-spark")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

data = [
    ("kouver", 31, "engineer"),
    ("ada",     8, "data"),
    ("grace",  85, "rear-admiral"),
    ("linus",  56, "kernel"),
]
df = spark.createDataFrame(data, ["name", "age", "role"])

print("\n--- raw ---")
df.show()

print("--- adults, name uppercased, sorted by age desc ---")
(
    df.filter(col("age") >= 18)
      .withColumn("name", upper(col("name")))
      .orderBy(col("age").desc())
      .show()
)

print(f"row count: {df.count()}")
input("press enter to quit and kill the UI...")
spark.stop()
