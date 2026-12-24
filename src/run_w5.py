import os, shutil, time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SID = "2026201232"
APP_NAME = f"w5_{SID}"

spark = (
    SparkSession.builder
    .appName(APP_NAME)
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "200")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

def bench(desc, fn):
    spark.sparkContext.setJobDescription(desc)
    t0 = time.perf_counter()
    res = fn()
    dt = time.perf_counter() - t0
    print(f"[BENCH] {desc}: {dt:.2f}s")
    return res, dt

# 1. Hazırlıq
spark.sparkContext.setJobDescription("addim 1 load & schema")
trips_raw = spark.read.parquet(f"trips_{SID}/month=*.parquet")
zones = spark.read.option("header", True).option("inferSchema", True).csv(f"zones_{SID}.csv")

row_count = trips_raw.count()
print(f"ROWS={row_count} | PARTITIONS={trips_raw.rdd.getNumPartitions()}")
trips_raw.printSchema()

# 2. Təmizləmə (Python UDF yoxdur)
bad_fare_cnt = trips_raw.filter((F.col("fare").isNull()) | (F.col("fare") <= 0) | (F.col("distance_km") <= 0)).count()
payment_variants = trips_raw.groupBy("payment").count().orderBy(F.desc("count")).collect()
print("BAD_FARE_CNT:", bad_fare_cnt)
print("PAYMENT_VARIANTS:", [(r["payment"], r["count"]) for r in payment_variants])

trips_clean = (
    trips_raw
    .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
    .withColumn("payment_clean", F.lower(F.trim(F.col("payment"))))
    .withColumn("day", F.to_date("pickup_ts"))
)

# 3. Broadcast Join vs No-Broadcast + Spark SQL
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
df_bcast = trips_clean.join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")
agg_bcast = df_bcast.groupBy("district", "day").agg(
    F.count("*").alias("trips"),
    F.round(F.sum("fare"), 2).alias("revenue"),
    F.round(F.avg("distance_km"), 2).alias("avg_dist_km"),
)
_, t_bcast = bench("addim 3 broadcast join agg", lambda: agg_bcast.write.mode("overwrite").parquet("_tmp_bcast"))
agg_bcast.explain("formatted")

trips_clean.createOrReplaceTempView("trips_clean")
zones.createOrReplaceTempView("zones")
sql_res = spark.sql("""
    SELECT /*+ BROADCAST(z) */ z.district, t.day,
           COUNT(*) AS trips, ROUND(SUM(t.fare), 2) AS revenue, ROUND(AVG(t.distance_km), 2) AS avg_dist_km
    FROM trips_clean t JOIN zones z ON t.pickup_zone = z.zone_id
    GROUP BY z.district, t.day
""")
sql_res.limit(5).show()

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
df_nobcast = trips_clean.join(zones, trips_clean.pickup_zone == zones.zone_id, "inner")
agg_nobcast = df_nobcast.groupBy("district", "day").agg(F.count("*").alias("trips"))
_, t_nobcast = bench("addim 3 no-broadcast join agg", lambda: agg_nobcast.write.mode("overwrite").parquet("_tmp_nobcast"))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

# 4. Skew və Salting
zone_counts, t_skew = bench(
    "addim 4 skew groupBy zone",
    lambda: trips_clean.groupBy("pickup_zone").agg(F.count("*").alias("cnt"), F.round(F.sum("fare"), 2).alias("rev")).collect()
)
total_clean = sum(r["cnt"] for r in zone_counts)
top_zone = max(zone_counts, key=lambda r: r["cnt"])
print(f"HOT_ZONE={top_zone['pickup_zone']} | CNT={top_zone['cnt']} | SHARE={top_zone['cnt']/total_clean*100:.2f}%")

SALT_BUCKETS = 16
salted = trips_clean.withColumn("salt", (F.rand(42) * SALT_BUCKETS).cast("int"))
stage1 = salted.groupBy("pickup_zone", "salt").agg(F.sum("fare").alias("partial_fare"), F.count("*").alias("partial_cnt"))
_, t_salt = bench(
    "addim 4 salted 2-stage agg",
    lambda: stage1.groupBy("pickup_zone").agg(F.round(F.sum("partial_fare"), 2).alias("rev"), F.sum("partial_cnt").alias("cnt")).collect()
)

# 5. shuffle.partitions (200 vs 8) və cache()
for p in [200, 8]:
    spark.conf.set("spark.sql.shuffle.partitions", str(p))
    bench(f"addim 5 uncached p={p}", lambda: (
        trips_clean.groupBy("payment_clean").count().collect(),
        trips_clean.groupBy("day").agg(F.sum("fare")).collect(),
    ))
    trips_clean.cache()
    trips_clean.count()
    bench(f"addim 5 cached p={p}", lambda: (
        trips_clean.groupBy("payment_clean").count().collect(),
        trips_clean.groupBy("day").agg(F.sum("fare")).collect(),
    ))
    trips_clean.unpersist()

# 6. Data lake + partition pruning
spark.conf.set("spark.sql.shuffle.partitions", "8")
out_lake = "output_lake/trips_daily_by_day"
bench("addim 6 write partitioned parquet", lambda: (
    df_bcast.write.mode("overwrite").partitionBy("day").parquet(out_lake)
))

part_dirs = [d for d in os.listdir(out_lake) if d.startswith("day=")]
parquet_files = sum(
    len([f for f in files if f.endswith(".parquet")])
    for _, _, files in os.walk(out_lake)
)
print(f"LAKE_PARTITIONS={len(part_dirs)} | PARQUET_FILES={parquet_files}")

pruned = spark.read.parquet(out_lake).filter(F.col("day") == "2026-02-15")
print("PRUNED_COUNT:", pruned.count())
pruned.explain("formatted")

# DuckDB müqayisəsi
try:
    import duckdb
    t0 = time.perf_counter()
    ddb_cnt = duckdb.sql(f"""
        SELECT z.district, CAST(t.pickup_ts AS DATE) AS day, COUNT(*) AS trips, SUM(t.fare) AS revenue, AVG(t.distance_km) AS avg_dist
        FROM read_parquet('trips_{SID}/month=*.parquet') t
        JOIN read_csv_auto('zones_{SID}.csv') z ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
        GROUP BY 1, 2
    """).fetchall()
    print(f"[BENCH] DuckDB equivalent agg: {time.perf_counter()-t0:.2f}s | rows={len(ddb_cnt)}")
except Exception as e:
    print("DUCKDB_SKIPPED:", e)

for d in ["_tmp_bcast", "_tmp_nobcast"]:
    shutil.rmtree(d, ignore_errors=True)

print("Spark UI açıqdır: http://localhost:4040 — skrinləri çək, sonra Enter bas.")
input()
spark.stop()
