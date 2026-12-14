import argparse
import json
from pyspark.sql import SparkSession


parser = argparse.ArgumentParser()
parser.add_argument("--source", required=True)
parser.add_argument("--target", required=True)
args = parser.parse_args()

spark = SparkSession.builder.appName("hdfs-integration-smoke").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
source = spark.read.parquet(args.source)
sample = source.filter("anio = 2025 AND semana_epidemiologica IN (1, 2)")
count = sample.count()
if count == 0:
    raise RuntimeError("La muestra mock 2025/01-02 está vacía")
sample.write.mode("overwrite").partitionBy("anio", "semana_epidemiologica").parquet(args.target)
roundtrip = spark.read.parquet(args.target)
roundtrip_count = roundtrip.count()
if roundtrip_count != count:
    raise RuntimeError(f"Round trip HDFS distinto: {count} != {roundtrip_count}")
print(json.dumps({"mock": True, "written": count, "read_back": roundtrip_count, "target": args.target}))
spark.stop()
