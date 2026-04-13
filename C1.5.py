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
    
# Đảm bảo đã đọc các DataFrame
match_df = read_table("Match")
team_df = read_table("Team")

# Tạo cột total_goals = home_team_goal + away_team_goal (coalesce để thay null bằng 0)
match_goals = match_df.withColumn(
    "total_goals",
    F.coalesce(F.col("home_team_goal"), F.lit(0)) + F.coalesce(F.col("away_team_goal"), F.lit(0))
)

# Join để lấy tên đội chủ và đội khách
home_names = team_df.select(F.col("team_api_id").alias("home_team_api_id"), F.col("team_long_name").alias("home_team_name"))
away_names = team_df.select(F.col("team_api_id").alias("away_team_api_id"), F.col("team_long_name").alias("away_team_name"))

match_with_names = match_goals \
    .join(home_names, on="home_team_api_id", how="left") \
    .join(away_names, on="away_team_api_id", how="left")

# Chọn cột cần thiết, sắp xếp theo total_goals giảm dần, tie-breaker theo date
top15 = match_with_names.select(
    "id",
    "date",
    "home_team_api_id",
    "home_team_name",
    "away_team_api_id",
    "away_team_name",
    F.col("home_team_goal"),
    F.col("away_team_goal"),
    F.col("total_goals")
).orderBy(F.col("total_goals").desc(), F.col("date").asc()).limit(15)

# Hiển thị kết quả
top15.show(15, truncate=False)

