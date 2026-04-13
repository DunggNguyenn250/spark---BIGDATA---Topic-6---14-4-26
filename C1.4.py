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
    

# 1.4. Tính số bàn thắng trung bình mỗi trận theo từng giải đấu. 
# Đảm bảo đã đọc match_df; nếu chưa thì:
match_df = read_table("Match")

# Tạo cột total_goals = home_team_goal + away_team_goal (dùng coalesce để thay null bằng 0)
match_goals = match_df.withColumn(
    "total_goals",
    F.coalesce(F.col("home_team_goal"), F.lit(0)) + F.coalesce(F.col("away_team_goal"), F.lit(0))
)

# Nhóm theo league_id: tính trung bình bàn thắng mỗi trận và số trận
league_stats = match_goals.groupBy("league_id").agg(
    F.count("*").alias("match_count"),
    F.round(F.avg("total_goals"), 3).alias("avg_goals_per_match"),
    F.sum("total_goals").alias("total_goals")
).orderBy(F.col("avg_goals_per_match").desc())

# Nếu có bảng League, join để lấy tên giải; nếu không có, vẫn hiển thị league_id
try:
    league_df = read_table("League")
    result = league_stats.join(
        league_df,
        league_stats.league_id == league_df.id,  # hoặc league_df.league_id tùy schema
        how="left"
    ).select(
        F.coalesce(F.col("league_long_name"), F.col("league_name"), F.col("league_id").cast("string")).alias("league_name"),
        "match_count",
        "total_goals",
        "avg_goals_per_match"
    ).orderBy(F.col("avg_goals_per_match").desc())
except Exception:
    # Nếu không có bảng League, chỉ dùng league_id
    result = league_stats.select(
        F.col("league_id").cast("string").alias("league_name"),
        "match_count",
        "total_goals",
        "avg_goals_per_match"
    )

# Hiển thị kết quả (toàn bộ hoặc top N)
result.show(50, truncate=False)   # thay 50 bằng số dòng bạn muốn xem


