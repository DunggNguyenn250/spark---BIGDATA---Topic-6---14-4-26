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
    

    
# Đảm bảo đã có hàm read_table và spark session
match_df = read_table("Match")
team_df = read_table("Team")

# Chuẩn bị: thay null bằng 0 cho các cột goal
m = match_df.withColumn("home_goal", F.coalesce(F.col("home_team_goal"), F.lit(0))) \
            .withColumn("away_goal", F.coalesce(F.col("away_team_goal"), F.lit(0)))

# Tính tổng bàn thắng và bàn thua khi là đội chủ
home_stats = m.groupBy("home_team_api_id").agg(
    F.sum("home_goal").alias("home_goals_for"),
    F.sum("away_goal").alias("home_goals_against"),
    F.count("*").alias("home_matches")
).withColumnRenamed("home_team_api_id", "team_api_id")

# Tính tổng bàn thắng và bàn thua khi là đội khách
away_stats = m.groupBy("away_team_api_id").agg(
    F.sum("away_goal").alias("away_goals_for"),
    F.sum("home_goal").alias("away_goals_against"),
    F.count("*").alias("away_matches")
).withColumnRenamed("away_team_api_id", "team_api_id")

# Gộp home + away để có tổng cho mỗi team
from pyspark.sql import DataFrame

stats = home_stats.join(away_stats, on="team_api_id", how="full_outer") \
    .na.fill(0, subset=["home_goals_for","home_goals_against","away_goals_for","away_goals_against","home_matches","away_matches"]) \
    .withColumn("goals_for", F.col("home_goals_for") + F.col("away_goals_for")) \
    .withColumn("goals_against", F.col("home_goals_against") + F.col("away_goals_against")) \
    .withColumn("matches_played", F.col("home_matches") + F.col("away_matches")) \
    .select("team_api_id", "goals_for", "goals_against", "matches_played")

# Tính hiệu số và join tên đội (sửa: dùng alias để tránh ambiguous reference)
s = stats.alias("s")
t = team_df.alias("t")

res = s.withColumn("goal_diff", F.col("goals_for") - F.col("goals_against")) \
    .join(t, s["team_api_id"] == t["team_api_id"], how="left") \
    .select(
        F.coalesce(t["team_long_name"], t["team_short_name"], s["team_api_id"].cast("string")).alias("team_name"),
        s["team_api_id"].alias("team_api_id"),
        s["matches_played"].alias("matches_played"),
        s["goals_for"].alias("goals_for"),
        s["goals_against"].alias("goals_against"),
        F.col("goal_diff")
    ).orderBy(F.col("goal_diff").desc(), F.col("goals_for").desc())

# Lấy top 10 và hiển thị
top10 = res.limit(10)
top10.show(10, truncate=False)
