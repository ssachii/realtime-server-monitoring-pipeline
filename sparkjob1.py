# spark job 1: memory & cpu monitoring

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_unixtime, to_timestamp, regexp_replace, date_format, when, avg,
    window, lit, round as spark_round, format_string, min as spark_min, row_number
)
from pyspark.sql.types import TimestampType
from pyspark.sql.window import Window as PySparkWindow

# threshold values (taken from thresholds.txt)
CPU_USAGE_THRESHOLD = 80.84
MEMORY_USAGE_THRESHOLD = 75.66

# input and output paths
CPU_DATA_SOURCE = ""     # path to cpu_data.csv
MEMORY_DATA_SOURCE = ""  # path to mem_data.csv
OUTPUT_DIRECTORY = ""    # path to store processed results

# initialize spark session
spark = SparkSession.builder.appName("ResourceMonitoringPipeline").getOrCreate()
print("--- Initializing Server Resource Anomaly Detection ---")

# read CSV data
cpu_df = spark.read.option("header", "true").csv(CPU_DATA_SOURCE)
mem_df = spark.read.option("header", "true").csv(MEMORY_DATA_SOURCE)

print("CPU rows:", cpu_df.count(), "Memory rows:", mem_df.count())


# timestamp ormalization function
def normalize_ts(df, ts_col):
    df = df.withColumn("ts_clean", regexp_replace(col(ts_col), r"[^\d\.\-: ]", ""))
    df = df.withColumn(
        "timestamp",
        when(col("ts_clean").rlike(r"^\d{13,}$"), from_unixtime(col("ts_clean").cast("double") / 1000))
        .when(col("ts_clean").rlike(r"^\d{9,10}$"), from_unixtime(col("ts_clean").cast("double")))
        .when(col("ts_clean").rlike(r"^\d+\.\d+$"), from_unixtime(col("ts_clean").cast("double")))
        .when(col("ts_clean").rlike(r"^\d{2}:\d{2}:\d{2}(\.\d+)?$"), to_timestamp(regexp_replace(col("ts_clean"), r"\.\d+$", ""), "HH:mm:ss"))
        .otherwise(to_timestamp(col("ts_clean")))
    )
    df = df.withColumn("ts_key", date_format(col("timestamp"), "HH:mm:ss"))
    return df

cpu_df = normalize_ts(cpu_df, "ts").withColumn("cpu_pct", col("cpu_pct").cast("float"))
mem_df = normalize_ts(mem_df, "ts").withColumn("mem_pct", col("mem_pct").cast("float"))

cpu_nulls = cpu_df.filter(col("timestamp").isNull()).count()
mem_nulls = mem_df.filter(col("timestamp").isNull()).count()
print(f"Unparsed CPU timestamps: {cpu_nulls}, MEM timestamps: {mem_nulls}")


# combine CPU and nemory data
combined_df = cpu_df.select("server_id", "ts_key", "timestamp", "cpu_pct") \
    .join(mem_df.select("server_id", "ts_key", "mem_pct"), ["server_id", "ts_key"], "inner")

print("Joined records:", combined_df.count())

first_ts = combined_df.agg(spark_min("timestamp")).collect()[0][0]
print("Earliest timestamp:", first_ts)


# window aggregation (30s window, 10s slide)
windowed_df = combined_df.groupBy(
    "server_id",
    window(col("timestamp"), "30 seconds", "10 seconds")
).agg(
    avg("cpu_pct").alias("avg_cpu"),
    avg("mem_pct").alias("avg_mem")
).filter(col("window.start") >= lit(first_ts))

window_spec = PySparkWindow.partitionBy("server_id").orderBy("window.start")
ranked_df = windowed_df.withColumn("rnk", row_number().over(window_spec)).filter(col("rnk") <= 720)


# alert generation logic
alert_df = ranked_df.withColumn(
    "avg_cpu_rounded", spark_round(col("avg_cpu"), 2)
).withColumn(
    "avg_mem_rounded", spark_round(col("avg_mem"), 2)
).withColumn(
    "alert",
    when(
        (col("avg_cpu_rounded") > CPU_USAGE_THRESHOLD) & (col("avg_mem_rounded") > MEMORY_USAGE_THRESHOLD),
        lit("High CPU + Memory stress")
    ).when(
        (col("avg_cpu_rounded") > CPU_USAGE_THRESHOLD) & (col("avg_mem_rounded") <= MEMORY_USAGE_THRESHOLD),
        lit("CPU spike suspected")
    ).when(
        (col("avg_mem_rounded") > MEMORY_USAGE_THRESHOLD) & (col("avg_cpu_rounded") <= CPU_USAGE_THRESHOLD),
        lit("Memory saturation suspected")
    ).otherwise(lit(""))
)


# final output formatting
final_df = alert_df.select(
    col("server_id"),
    date_format(col("window.start"), "HH:mm:ss").alias("window_start"),
    date_format(col("window.end"), "HH:mm:ss").alias("window_end"),
    format_string("%.2f", col("avg_cpu")).alias("avg_cpu"),
    format_string("%.2f", col("avg_mem")).alias("avg_mem"),
    col("alert")
).orderBy("server_id", "window_start")

final_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIRECTORY)


# summary
rows = final_df.count()
alerts = final_df.filter(col("alert") != "").count()
print(f"Done. Rows: {rows}, Alerts: {alerts}")
print(f"Output written to: {OUTPUT_DIRECTORY}")

spark.stop()
