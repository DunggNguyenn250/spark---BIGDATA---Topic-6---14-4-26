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
    

# --- Đọc bảng Player_Attributes và Player (nếu cần join tên) ---
pa = read_table("Player_Attributes")
player_df = None
try:
    player_df = read_table("Player")
except Exception:
    # Nếu không có bảng Player thì vẫn tiếp tục
    player_df = None

# In schema để bạn kiểm tra tên cột thực tế
print("Columns in Player_Attributes:", pa.columns)
pa.printSchema()

# --- Helper: chọn cột tồn tại hoặc trả literal 0 ---
def col_if_exists(df, *candidates):
    for c in candidates:
        if c in df.columns:
            return F.col(c)
    return F.lit(0)

# --- Ánh xạ các thuộc tính phổ biến sang tên cột thực tế ---
# (thứ tự candidates: ưu tiên tên phổ biến nhất trước)
shooting_col   = col_if_exists(pa, "shooting", "finishing", "shot_power", "volleys")
pace_col       = col_if_exists(pa, "pace", "sprint_speed", "acceleration")
dribbling_col  = col_if_exists(pa, "dribbling", "ball_control", "agility")
passing_col    = col_if_exists(pa, "passing", "short_passing", "long_passing")
defending_col  = col_if_exists(pa, "defending", "marking", "stand_tackle", "sliding_tackle")
physical_col   = col_if_exists(pa, "physical", "strength")
gk_col         = col_if_exists(pa, "goalkeeping", "gk_diving", "gk_handling", "gk_reflexes")

# --- Tạo các cột tạm an toàn (coalesce để thay null bằng 0) ---
pa2 = pa.withColumn("shooting_v",   F.coalesce(shooting_col, F.lit(0))) \
        .withColumn("pace_v",       F.coalesce(pace_col, F.lit(0))) \
        .withColumn("dribbling_v",  F.coalesce(dribbling_col, F.lit(0))) \
        .withColumn("passing_v",    F.coalesce(passing_col, F.lit(0))) \
        .withColumn("defending_v",  F.coalesce(defending_col, F.lit(0))) \
        .withColumn("physical_v",   F.coalesce(physical_col, F.lit(0))) \
        .withColumn("gk_v",         F.coalesce(gk_col, F.lit(0)))

# --- Tính score cho từng vai trò (có thể điều chỉnh trọng số) ---
scored = pa2.withColumn("GK_score",  F.col("gk_v")) \
            .withColumn("DEF_score", F.col("defending_v") + 0.5 * F.col("physical_v") + 0.3 * F.col("pace_v")) \
            .withColumn("MID_score", F.col("passing_v") + F.col("dribbling_v") + 0.3 * F.col("physical_v")) \
            .withColumn("FWD_score", F.col("shooting_v") + 0.6 * F.col("pace_v") + 0.4 * F.col("dribbling_v"))

# --- Trung bình score theo player_api_id nếu có nhiều bản ghi cho 1 player ---
role_avg = scored.groupBy("player_api_id").agg(
    F.round(F.avg("GK_score"), 2).alias("GK_score"),
    F.round(F.avg("DEF_score"), 2).alias("DEF_score"),
    F.round(F.avg("MID_score"), 2).alias("MID_score"),
    F.round(F.avg("FWD_score"), 2).alias("FWD_score"),
    F.count("*").alias("num_records")
)

# (Tùy chọn) lọc những player có quá ít bản ghi để tránh kết quả nhiễu
MIN_RECORDS = 1
role_avg = role_avg.filter(F.col("num_records") >= MIN_RECORDS)

# --- Chọn vị trí có score lớn nhất ---
role_choice = role_avg.withColumn(
    "best_role",
    F.when((F.col("GK_score") >= F.col("DEF_score")) & (F.col("GK_score") >= F.col("MID_score")) & (F.col("GK_score") >= F.col("FWD_score")), F.lit("GK"))
     .when((F.col("DEF_score") >= F.col("MID_score")) & (F.col("DEF_score") >= F.col("FWD_score")), F.lit("DEF"))
     .when(F.col("MID_score") >= F.col("FWD_score"), F.lit("MID"))
     .otherwise(F.lit("FWD"))
)

# --- Đếm số cầu thủ theo vị trí ưu tiên ---
pos_counts = role_choice.groupBy("best_role").agg(F.count("*").alias("num_players")).orderBy(F.col("num_players").desc())
print("Số cầu thủ theo vị trí ưu tiên:")
pos_counts.show(truncate=False)

# --- (Tùy chọn) Hiển thị một vài cầu thủ mẫu cho mỗi vị trí ---
if player_df is not None:
    p = player_df.alias("p")
    rc = role_choice.alias("r")
    sample_players = rc.join(p, rc.player_api_id == p.player_api_id, how="left") \
                       .select("r.player_api_id", "p.player_name", "r.best_role", "r.num_records") \
                       .orderBy("r.best_role", F.col("r.num_records").desc())
else:
    sample_players = role_choice.select("player_api_id", "best_role", "num_records").orderBy("best_role", F.col("num_records").desc())

print("Một vài cầu thủ mẫu theo vị trí:")
sample_players.show(50, truncate=False)

# --- Kết thúc ---
spark.stop()
