from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import os

# Khuyến nghị: đặt jar và db vào thư mục không có khoảng trắng

jar_path = "file:///C:/jars/sqlite-jdbc-3.51.3.0.jar"
db_path = "D:/File/CODE/BIG DATA/database.sqlite"

# Kiểm tra tồn tại: với jar dùng đường dẫn file thực (bỏ file:/// khi kiểm tra)
jar_file = jar_path.replace("file:///", "")

if not os.path.exists(jar_file):
    raise FileNotFoundError(f"JAR driver không tìm thấy: {jar_file}")
if not os.path.exists(db_path):
    raise FileNotFoundError(f"SQLite DB không tìm thấy: {db_path}")

jdbc_url = f"jdbc:sqlite:{db_path}"

# Tạo SparkSession 1 lần (không tạo 2 lần)
spark = SparkSession.builder \
    .appName("SQLite-Spark") \
    .config("spark.jars", jar_path) \
    .config("spark.driver.extraClassPath", jar_file) \
    .config("spark.executor.extraClassPath", jar_file) \
    .getOrCreate()

def read_table(table_name):
    try:
        return spark.read.format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", table_name) \
            .option("driver", "org.sqlite.JDBC") \
            .load()
    except Exception as e:
        print(f"Warning: failed to read {table_name} directly: {e}")
        alt = f"(SELECT * FROM \"{table_name}\") AS {table_name.lower()}"
        return spark.read.format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", alt) \
            .option("driver", "org.sqlite.JDBC") \
            .load()
    
# Đảm bảo đã có hàm read_table và đã tạo spark
player_attr_df = read_table("Player_Attributes")
player_df = read_table("Player")

# Nếu cột overall có tên khác, kiểm tra schema:
# player_attr_df.printSchema()

# loại bỏ record null nếu cần
player_attr_df = player_attr_df.filter(F.col("overall_rating").isNotNull())

# tính overall trung bình theo player_api_id
avg_overall = player_attr_df.groupBy("player_api_id") \
    .agg(
        F.round(F.avg(F.col("overall_rating")), 2).alias("avg_overall"),
        F.count("*").alias("num_records")
    )

# đặt alias cho 2 DataFrame trước khi join để tránh ambiguous reference
a = avg_overall.alias("a")
p = player_df.alias("p")

# join rõ ràng: dùng a.player_api_id = p.player_api_id
top10 = a.join(p, a["player_api_id"] == p["player_api_id"], how="left") \
    .select(
        F.coalesce(p["player_name"], a["player_api_id"].cast("string")).alias("player_name"),
        a["player_api_id"].alias("player_api_id"),
        a["avg_overall"],
        a["num_records"]
    ) \
    .orderBy(F.col("avg_overall").desc(), F.col("player_name")) \
    .limit(10)

top10.show(10, truncate=False)
