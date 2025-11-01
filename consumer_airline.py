from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, regexp_extract, lower, col, count
import os

# =========================
# ✅ Hadoop Setup (Windows only)
# =========================
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += os.pathsep + os.path.join("C:\\hadoop", "bin")

# =========================
# ✅ Create Spark Session with Kafka Support
# =========================
spark = (
    SparkSession.builder
    .appName("AirlineTweetAnalysis")
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1")
    .config("spark.driver.extraClassPath", "C:\\spark\\jars\\*")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =========================
# ✅ Read Stream from Kafka
# =========================
df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "airline_tweets")
    .option("startingOffsets", "latest")
    .load()
)

# Convert Kafka message to string and extract JSON fields
lines = df.selectExpr("CAST(value AS STRING) as json_str")

# Parse JSON string into columns
from pyspark.sql.functions import from_json
from pyspark.sql.types import StructType, StringType

schema = (
    StructType()
    .add("id", StringType())
    .add("text", StringType())
    .add("sentiment", StringType())
    .add("timestamp", StringType())
)

tweets = lines.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

# =========================
# ✅ Hashtag Extraction
# =========================
hashtags = tweets.select(
    explode(
        split(lower(col("text")), " ")
    ).alias("word"),
    col("sentiment")
).filter(col("word").startswith("#"))

hashtags = hashtags.withColumn("hashtag", regexp_extract(col("word"), r"(#\w+)", 1))

# =========================
# ✅ Hashtag Frequency
# =========================
hashtag_counts = (
    hashtags.groupBy("hashtag")
    .count()
    .orderBy(col("count").desc())
)

# =========================
# ✅ Sentiment Distribution
# =========================
sentiment_counts = (
    tweets.groupBy("sentiment")
    .agg(count("*").alias("count"))
    .orderBy(col("count").desc())
)

# =========================
# ✅ Output to Console
# =========================
query1 = (
    hashtag_counts.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

query2 = (
    sentiment_counts.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

query1.awaitTermination()
query2.awaitTermination()
