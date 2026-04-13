from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType
from pyspark.sql.window import Window
import os

spark = SparkSession.builder.appName("Streaming-Top5-AwayWins-BySeason").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Thư mục stream (PHẢI LÀ THƯ MỤC, không phải file)
stream_dir = "D:/stream_match_csv"
os.makedirs(stream_dir, exist_ok=True)

# Định nghĩa schema tĩnh cho file CSV
schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("season", StringType(), True),
    StructField("date", StringType(), True),  # hoặc DateType nếu bạn parse sau
    StructField("home_team_api_id", IntegerType(), True),
    StructField("away_team_api_id", IntegerType(), True),
    StructField("home_team_goal", IntegerType(), True),
    StructField("away_team_goal", IntegerType(), True)
])

# Đọc stream từ thư mục (không dùng inferSchema)
match_stream = spark.readStream \
    .option("header", "true") \
    .option("sep", ",") \
    .option("maxFilesPerTrigger", 1) \
    .schema(schema) \
    .csv(stream_dir)

# (Phần còn lại của pipeline giữ nguyên: chuyển đổi, foreachBatch, v.v.)
# Ví dụ đơn giản: thêm cột away_win_flag và in ra console để test
m = match_stream.withColumn("home_goal", F.coalesce(F.col("home_team_goal"), F.lit(0))) \
                .withColumn("away_goal", F.coalesce(F.col("away_team_goal"), F.lit(0))) \
                .withColumn("away_win_flag", F.when(F.col("away_goal") > F.col("home_goal"), 1).otherwise(0))

query = m.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("checkpointLocation", "D:/stream_checkpoints/c2") \
    .start()

query.awaitTermination()