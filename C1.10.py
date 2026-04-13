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
    

    
# Đọc bảng Match trước khi dùng
match_df = read_table("Match")


# Tạo các cột home_goal, away_goal an toàn (null -> 0)
m = match_df.withColumn("home_goal", F.coalesce(F.col("home_team_goal"), F.lit(0))) \
            .withColumn("away_goal", F.coalesce(F.col("away_team_goal"), F.lit(0)))

# Tính tổng bàn và phân loại goal_level
m2 = m.withColumn("total_goals", F.col("home_goal") + F.col("away_goal")) \
      .withColumn(
          "goal_level",
          F.when(F.col("total_goals") < 2, F.lit("low"))
           .when((F.col("total_goals") >= 2) & (F.col("total_goals") < 5), F.lit("normal"))
           .otherwise(F.lit("high"))
      )

# Hiển thị mẫu
m2.select("id", "date", "home_team_api_id", "away_team_api_id", "home_goal", "away_goal", "total_goals", "goal_level") \
   .orderBy(F.col("date").asc()) \
   .show(30, truncate=False)
