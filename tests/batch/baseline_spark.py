import sys
import uuid
from datetime import date
from time import perf_counter

from pyspark.sql import functions as F
import baseline as b

spark = b.session()
spark.sparkContext.setLogLevel("ERROR")
root = "hdfs://namenode:9000/data/batch-tests/" + uuid.uuid4().hex
start, end = date(2024, 1, 1), date(2024, 2, 1)
hn, oa = "VN-HN-001", "OAQ-7441"


def timed(path, name):
    t = perf_counter()
    result = b.run(spark, path, root + "/" + name, ["VN"], start, end)
    print(name, "seconds", round(perf_counter() - t, 3))
    return result


def row(x, day=1, station=hn, simulated=False, country="VN", stamp=None):
    return (station, "openaq" if station == oa else "open_meteo", country,
            stamp or f"2024-01-{day:02}T08:00:00+07:00", float(x) if x is not None else None, simulated)


rows = [row(i, i) for i in range(1, 21)]
rows += [row(0, station=oa), row(1000, stamp="2024-01-01T00:00:00Z")]
rows += [row(x, 21+i) for i,x in enumerate([None, -1, 1001, "nan", "inf", "-inf"])]
rows += [row(42, 27, simulated=True), row(9, 28, country="TH"),
         row(8, stamp="2024-02-01T00:00:00Z"), row(7, stamp="2024-01-01T01:00:00+07:00")]
fixture = spark.createDataFrame(rows, "station_id string, source string, country string, stamp string, pm25 double, is_simulated boolean")
fixture = fixture.withColumn("event_time", F.to_timestamp("stamp")).drop("stamp")
fixture.write.partitionBy("country").parquet(root + "/aq")
spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
out = timed(root + "/aq", "synthetic")
expected = {(hn,1):(10.5, 35**0.5, 19., 20), (oa,1):(0.,0.,0.,1), (hn,0):(1000.,0.,1000.,1)}
actual = {(r.station_id,r.hour_of_day):tuple(r[2:6]) for r in out.collect()}
assert actual == expected, actual
assert sorted(timed(root + "/aq", "synthetic").collect()) == sorted(out.collect())
print("PASS synthetic statistics, UTC, exclusions, missing hours, identity, exact counts, replay")
try:
    b.aggregate(b.history(fixture.withColumn("station_id", F.lit(hn))))
    raise AssertionError("collision")
except ValueError as e:
    assert "shared" in str(e)
print("PASS cross-source collision rejected")
real = sys.argv[1]
assert spark.read.parquet(real).count() == 803
result = timed(real, "baseline")
summary = result.groupBy("station_id").agg(
    F.count("*").alias("hours"), F.sum("sample_count").alias("samples"),
    F.min("sample_count"), F.max("sample_count"), F.min("std_pm25"), F.max("std_pm25"),
    F.sum(((F.col("sample_count") >= 30) & (F.col("std_pm25") >= 1)).cast("int")).alias("eligible"))
for r in summary.collect():
    print(r)
assert {r.station_id:r.samples for r in summary.collect()} == {hn:744, oa:59}
for r in result.where("hour_of_day in (0,1)").orderBy(*b.KEY).collect():
    print(r)
import csv
with open("/tmp/" + sys.argv[2], "w", newline="") as stream:
    writer = csv.writer(stream)
    writer.writerow(result.columns)
    writer.writerows(result.orderBy(*b.KEY).collect())
print("PASS real Parquet baseline")
