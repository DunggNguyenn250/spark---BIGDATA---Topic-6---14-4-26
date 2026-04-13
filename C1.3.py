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
    
# 1.3. Tìm 20 đội bóng có số trận thắng nhiều nhất trong bảng Match. 
# Đảm bảo đã đọc match_df và team_df
match_df = read_table("Match")
team_df = read_table("Team")

# Tạo cột winner_team_id: home nếu home_team_goal > away_team_goal,
# away nếu ngược lại, None nếu hòa hoặc thiếu dữ liệu
winner_df = match_df.withColumn(
    "winner_team_id",
    F.when(F.col("home_team_goal") > F.col("away_team_goal"), F.col("home_team_api_id"))
     .when(F.col("away_team_goal") > F.col("home_team_goal"), F.col("away_team_api_id"))
     .otherwise(None)
)

# Lọc bỏ các trận không có người thắng (hòa hoặc null)
wins_only = winner_df.filter(F.col("winner_team_id").isNotNull())

# Đếm số trận thắng theo team id
win_count_df = wins_only.groupBy("winner_team_id").agg(F.count("*").alias("wins"))

# Join với team_df để lấy tên đội; nếu không có match trên team_api_id, dùng left join
result_df = win_count_df.join(
    team_df,
    win_count_df.winner_team_id == team_df.team_api_id,
    how="left"
).select(
    F.coalesce(F.col("team_long_name"), F.col("team_short_name"), F.col("winner_team_id").cast("string")).alias("team_name"),
    "wins"
).orderBy(F.col("wins").desc(), F.col("team_name"))

# Lấy top 20 và hiển thị
top20 = result_df.limit(20)
top20.show(truncate=False)
