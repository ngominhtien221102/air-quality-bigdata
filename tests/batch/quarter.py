import sys
import time
from zipfile import ZipFile
from datetime import date

import baseline
import job

spark = baseline.session()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
sandbox = sys.argv[1]
base = job.ROOT + "/batch-tests/" + sandbox
print("sandbox", base)
with ZipFile("/tmp/" + sandbox + ".zip") as archive:
    for name in archive.namelist():
        if "/" in name or not name.endswith(".jsonl"):
            raise ValueError(name)
        path = sc._jvm.org.apache.hadoop.fs.Path(base + "/raw/openmeteo_aq/" + name)
        stream = path.getFileSystem(sc._jsc.hadoopConfiguration()).create(path, False)
        try:
            stream.write(bytearray(archive.read(name)))
        finally:
            stream.close()
start = time.perf_counter()
for month in ("01", "02", "03"):
    job.run(spark, "VN", "2024-" + month, "open_meteo", sandbox)
print("ETL seconds", round(time.perf_counter()-start,3))
aq = base + "/parquet/aq"
spark.read.parquet(aq).createOrReplaceTempView("aq")
spark.sql("select station_id,count(*) observations from aq group by station_id order by station_id").show()
start = time.perf_counter()
result = baseline.run(spark, aq, base + "/quarter", None, date(2024,1,1), date(2024,4,1))
print("baseline seconds", round(time.perf_counter()-start,3))
result.createOrReplaceTempView("stats")
summary = spark.sql("""select station_id,sum(sample_count) samples,count(*) groups,
 min(sample_count) min_n,max(sample_count) max_n,min(std_pm25) min_std,max(std_pm25) max_std,
 count_if(sample_count>=30 and std_pm25>=1) eligible from stats group by station_id order by station_id""")
summary.show(truncate=False)
assert summary.count() == 5 and all(r.min_n == r.max_n == 91 and r.groups == 24 for r in summary.collect())
print("PASS real quarter")
