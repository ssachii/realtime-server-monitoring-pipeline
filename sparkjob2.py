# spark job 2: network & disk monitoring

from pyspark.sql import SparkSession, Window as PySparkWindow
from pyspark.sql.functions import (
    col, window, max as spark_max, from_unixtime, unix_timestamp,
    date_format, when, lit, round as spark_round, min as spark_min,
    row_number
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import os
import shutil

# input and output paths
NET_DATA_CSV = ""     # path to net_data.csv
DISK_DATA_CSV = ""    # path to disk_data.csv
OUTPUT_CSV = ""       # path to store processed results

# threshold values (taken from thresholds.txt)
NET_IN_THRESHOLD = 7664.64
DISK_IO_THRESHOLD = 2338.59

# window settings
WINDOW_SIZE = "30 seconds"
SLIDE_INTERVAL = "10 seconds"
MAX_WINDOWS_PER_SERVER = 720

# spark initialization
spark = SparkSession.builder \
    .appName("ResourceMonitoring_NetworkDiskJob") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# define schemas
net_schema = StructType([
    StructField("ts", StringType(), True),
    StructField("server_id", StringType(), True),
    StructField("net_in", DoubleType(), True),
    StructField("net_out", DoubleType(), True)
])

disk_schema = StructType([
    StructField("ts", StringType(), True),
    StructField("server_id", StringType(), True),
    StructField("disk_io", DoubleType(), True)
])


# data loading
print("Reading Network and Disk data...")
net_df = spark.read.csv(NET_DATA_CSV, header=True, schema=net_schema)
disk_df = spark.read.csv(DISK_DATA_CSV, header=True, schema=disk_schema)

if net_df.rdd.isEmpty() or disk_df.rdd.isEmpty():
    print("Error: One or both input CSV files are empty. Exiting.")
    spark.stop()
    exit()


# timestamp conversion
print("Converting timestamps (assuming HH:mm:ss format)...")
net_df = net_df.withColumn("timestamp", unix_timestamp(col("ts"), "HH:mm:ss").cast(TimestampType()))
disk_df = disk_df.withColumn("timestamp", unix_timestamp(col("ts"), "HH:mm:ss").cast(TimestampType()))

net_df = net_df.na.drop(subset=["timestamp"])
disk_df = disk_df.na.drop(subset=["timestamp"])


# join network & disk data
print("Joining network and disk data...")
combined_df = net_df.alias("net").join(
    disk_df.alias("disk"),
    (col("net.timestamp") == col("disk.timestamp")) &
    (col("net.server_id") == col("disk.server_id")),
    "inner"
).select(
    col("net.timestamp").alias("timestamp"),
    col("net.server_id").alias("server_id"),
    col("net.net_in"),
    col("disk.disk_io")
)

initial_join_count = combined_df.count()
print(f"Total records after join: {initial_join_count}")
if initial_join_count == 0:
    print("Error: No records found after joining. Check timestamps/server_ids. Exiting.")
    spark.stop()
    exit()


# windowed aggregation
earliest_time = combined_df.agg(spark_min("timestamp")).first()[0]
if earliest_time:
    print(f"Earliest timestamp in data: {earliest_time}")
else:
    print("Warning: Could not determine earliest timestamp.")

print("Applying windowing and aggregation...")
windowed_agg_df = combined_df.groupBy(
    col("server_id"),
    window(col("timestamp"), WINDOW_SIZE, SLIDE_INTERVAL, startTime="0 seconds")
).agg(
    spark_max("net_in").alias("max_net_in"),
    spark_max("disk_io").alias("max_disk_io")
)

initial_window_count = windowed_agg_df.count()
print(f"Total windows generated before filtering: {initial_window_count}")

if earliest_time:
    valid_start_windows = windowed_agg_df.filter(col("window.start") >= lit(earliest_time))
    print(f"Windows after filtering before earliest time: {valid_start_windows.count()}")
else:
    valid_start_windows = windowed_agg_df


# limit to N windows per server
print(f"Applying row number and limiting to {MAX_WINDOWS_PER_SERVER} windows per server...")
window_spec = PySparkWindow.partitionBy("server_id").orderBy(col("window.start").asc())
sequenced_windows = valid_start_windows.withColumn("window_seq_num", row_number().over(window_spec))
windowed_df = sequenced_windows.filter(col("window_seq_num") <= MAX_WINDOWS_PER_SERVER).drop("window_seq_num")

filtered_window_count = windowed_df.count()
rows_removed = initial_window_count - filtered_window_count
print(f"Total windows after limiting: {filtered_window_count}")
print(f"Rows removed by sequence filter: {rows_removed}")


# alerting logic
print("Applying alerting logic...")
alerted_df = windowed_df.withColumn(
    "alert",
    when(
        (col("max_net_in") > NET_IN_THRESHOLD) & (col("max_disk_io") > DISK_IO_THRESHOLD),
        lit("Network flood + Disk thrash suspected")
    ).when(
        (col("max_net_in") > NET_IN_THRESHOLD) & (col("max_disk_io") <= DISK_IO_THRESHOLD),
        lit("Possible DDoS")
    ).when(
        (col("max_disk_io") > DISK_IO_THRESHOLD) & (col("max_net_in") <= NET_IN_THRESHOLD),
        lit("Disk thrash suspected")
    ).otherwise(lit("Normal"))
)


# final output formatting
print("Formatting final output...")
result_df = alerted_df.select(
    col("server_id"),
    date_format(col("window.start"), "HH:mm:ss").alias("window_start"),
    date_format(col("window.end"), "HH:mm:ss").alias("window_end"),
    spark_round(col("max_net_in"), 2).cast(StringType()).alias("max_net_in"),
    spark_round(col("max_disk_io"), 2).cast(StringType()).alias("max_disk_io"),
    col("alert")
).orderBy("server_id", "window_start")

final_row_count = result_df.count()
print(f"Final row count to be written: {final_row_count}")

print("\nSample results (first 20 rows):")
result_df.show(20, truncate=False)


# output file handling
temp_output_dir = "temp_net_disk_output"
print(f"\nWriting results to temporary directory: {temp_output_dir}")
result_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(temp_output_dir)

try:
    part_file_found = False
    for file in os.listdir(temp_output_dir):
        if file.startswith("part-") and file.endswith(".csv"):
            source_path = os.path.join(temp_output_dir, file)
            print(f"Moving {source_path} to {OUTPUT_CSV}")
            shutil.move(source_path, OUTPUT_CSV)
            part_file_found = True
            break

    if part_file_found:
        print(f"Successfully saved output to {OUTPUT_CSV}")
    else:
        print(f"Error: No part-*.csv file found in {temp_output_dir}")

    print(f"Removing temporary directory: {temp_output_dir}")
    shutil.rmtree(temp_output_dir)
except Exception as e:
    print(f"Error during file moving/cleanup: {e}")


# job completion
print("\nSpark Job 2 finished successfully.")
spark.stop()
