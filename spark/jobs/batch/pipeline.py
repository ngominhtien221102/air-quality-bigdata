"""One isolated Spark context per invocation. No production targets or network DB clients."""
import argparse
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter
from urllib.request import urlopen
from zipfile import ZipFile

from pyspark.sql import functions as F

import hourly
import hourly_es
import hourly_job
import job
import weather_job as wx
from hourly_document import serialize
from publish_baseline import Publisher


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class Timer:
    def __init__(self, spark, trial):
        self.sc = spark.sparkContext
        self.trial = trial
        self.times = {}
        self.jvm = self.sc._jvm.java.lang.Runtime.getRuntime()
        self.cpu = self.driver_cpu()

    def driver_cpu(self):
        fields = Path(f"/proc/{os.getppid()}/stat").read_text().split()
        return sum(map(int,fields[13:15])) / os.sysconf("SC_CLK_TCK")

    @contextmanager
    def stage(self, label):
        self.sc.setJobGroup(self.trial + label, label)
        print("START", self.trial, label, flush=True)
        start = perf_counter()
        try:
            yield
        except Exception:
            print("FAILED", self.trial, label, flush=True)
            raise
        self.times[label] = round(perf_counter()-start,4)
        print("DONE", label, self.times[label], flush=True)

    def metrics(self):
        def status(name):
            with urlopen(self.sc.uiWebUrl+"/api/v1/applications/"+self.sc.applicationId+"/"+name,timeout=20) as response:
                return json.load(response)
        out = {"driver_jvm_cpu_s":round(self.driver_cpu()-self.cpu,3),
               "driver_heap_used":self.jvm.totalMemory()-self.jvm.freeMemory()}
        tracker = self.sc.statusTracker()
        try:
            stages = status("stages?status=complete&details=false")
            for label in self.times:
                ids = {int(i) for j in tracker.getJobIdsForGroup(self.trial+label)
                       for i in tracker.getJobInfo(j).stageIds}
                info = [s for s in stages if s["stageId"] in ids]
                fields = ("inputBytes","inputRecords","shuffleReadBytes","shuffleWriteBytes",
                          "memoryBytesSpilled","diskBytesSpilled","executorCpuTime","executorRunTime")
                out[label] = {k:sum(s[k] for s in info) for k in fields if info and all(k in s for s in info)}
            out["executors"] = [{k:e.get(k) for k in ("id","totalCores","memoryUsed","maxMemory","peakMemoryMetrics")}
                                for e in status("executors") if e["id"]!="driver"]
        except Exception as exc:
            print("metrics unavailable", type(exc).__name__)
        return out


def upload(spark, bundle, base):
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path
    fs = path(base).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    require(not fs.exists(path(base)), "refuse to reuse existing sandbox")
    with ZipFile(bundle) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        for item in manifest["slices"]:
            name = item["name"]
            require(".." not in name and ":" not in name and not name.startswith("/"), "unsafe input")
            payload = archive.read(name)
            require(hashlib.sha256(payload).hexdigest()==item["sha256"], "raw checksum")
            stream = fs.create(path(base+"/raw/"+name), False)
            try:
                stream.write(bytearray(payload))
            finally:
                stream.close()
    return manifest


def storage(spark, root):
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(root)
    files = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).listFiles(path, True)
    sizes = []
    while files.hasNext():
        f = files.next()
        if f.getPath().getName().endswith(".parquet"):
            sizes.append(f.getLen())
    return {"bytes":sum(sizes),"files":len(sizes),"min":min(sizes),"max":max(sizes)}


def digest(df):
    # Only for bounded validation sets. Compare business fields in deterministic key order.
    sha = hashlib.sha256()
    for line in df.orderBy("station_id","event_time").toJSON().toLocalIterator():
        sha.update(line.encode()+b"\n")
    return sha.hexdigest()


def readback(index, expected):
    name = index.name
    count = hourly_es.request("GET", "/"+name+"/_count")
    require(count["count"]==len(expected) and not count["_shards"]["failed"], "ES count")
    query = {"size":500, "sort":["hour_ts","station_id"]}
    remaining = dict(expected)
    while remaining:
        result = hourly_es.request("POST", "/"+name+"/_search",query)
        hits = result["hits"]["hits"]
        require(hits and not result["timed_out"] and not result["_shards"]["failed"], "ES read failure")
        for hit in hits:
            require(remaining.pop(hit["_id"])==hit["_source"], "ES document mismatch")
        query["search_after"] = hits[-1]["sort"]


def measure_query(aq, name):
    frame = aq
    if name.startswith("selective"):
        frame = frame.where((F.col("country")==aq.sparkSession.conf.get("batch.country")) &
                            (F.col("year")==int(aq.sparkSession.conf.get("batch.year"))) &
                            (F.col("month")==int(aq.sparkSession.conf.get("batch.month"))))
    frame = frame.select("pm25") if name.endswith("project") else frame
    query = frame.agg(F.sum(F.xxhash64(*frame.columns).cast("decimal(38,0)")), F.count("*"))
    result = query.first()
    plan = query._jdf.queryExecution().executedPlan().toString()
    return {"rows":result[1],"plan":plan}


def execute(spark, folder, name, number, mode, replay):
    trial = name+"-"+str(number)
    base = wx.sandbox_root(trial)
    timer = Timer(spark,trial)
    started = perf_counter()
    with timer.stage("upload"):
        m = upload(spark,folder/"raw.zip",base)
    scope = m["scope"]
    source = "all" if len(m["sources"])==2 else m["sources"][0]
    root = base + "/parquet/"
    partitions = [(country,p) for country in m["countries"] for p in m["periods"]]
    quality = {}
    for kind in ("aq","wx"):
        with timer.stage(kind):
            for country,period in partitions:
                stats = {}
                if kind=="aq":
                    job.run(spark,country,period,source,trial,routed=mode=="routed",metrics=stats)
                else:
                    stations = [s for s in m["weather"] if wx.CATALOG[s]["country"]==country]
                    wx.run(spark,trial,country,period,stations,routed=mode=="routed",metrics=stats)
                quality[kind+country+period] = stats
    with timer.stage("integrity"):
        aq, weather = [spark.read.parquet(root+k) for k in ("aq","wx")]
        for frame in (aq,weather):
            wx.unique(frame)
            require(not frame.where("year != year(event_time) or month != month(event_time)").take(1),
                    "UTC membership")
            actual = {(r.country,f"{r.year:04}-{r.month:02}") for r in frame.select("country","year","month").distinct().collect()}
            require(actual==set(partitions),"partition coverage")
        hashes = {"aq":digest(aq),"wx":digest(weather)}
        files = {k:storage(spark,root+k) for k in ("aq","wx")}
        station_counts = [list(r) for r in aq.groupBy("source","station_id").count().orderBy("station_id").collect()]
        require({r[0] for r in station_counts}==set(m["sources"]),"missing AQ source")
    with timer.stage("join"):
        joined = aq.select(*wx.KEY,"source").join(weather.select(*wx.KEY,F.lit(1).alias("wx")),wx.KEY,"full")
        matches = {r.source or "weather_only":[r.n,r.matched] for r in joined.groupBy("source").agg(
            F.count("*").alias("n"), F.count("wx").alias("matched")).collect()}
        n = aq.count()
        w = weather.count()
        require(sum(v[0] for k,v in matches.items() if k!="weather_only")==n and
                sum(v[1] for v in matches.values())==w,"join multiplied rows")
        if "open_meteo" in matches:
            require(matches["open_meteo"][0]==matches["open_meteo"][1],"missing weather")
        require(matches.get("openaq",[0,0])[1]==0,"unexpected OpenAQ identity")
    with timer.stage("baseline"):
        pub = Publisher(spark,trial)
        pub.publish(scope,confirm=True)
        pub.export(str(folder/trial))
        baseline = spark.read.parquet(pub.target)
        eligible = baseline.where("sample_count>=30 and std_pm25>=1").count()
        baseline_rows = baseline.count()
        require(baseline.agg(F.sum("sample_count")).first()[0]==aq.where("pm25 between 0 and 1000").count(),
                "incorrect baseline sample count")
    with timer.stage("hourly"):
        groups = hourly.aggregate(aq).persist()
        stats = hourly.validate(groups)
        documents = dict(serialize(r) for r in groups.where("pm25 is not null").toLocalIterator())
        groups.unpersist()
        require(len(documents)==stats["eligible"] and documents,"hourly ID collision or empty")
    index = hourly_es.Sandbox()
    try:
        with timer.stage("es"):
            index.create()
            index.publish(documents.items())
        with timer.stage("verify_es"):
            readback(index,documents)
        if replay:
            with timer.stage("replay_es"):
                index.publish(documents.items())
                readback(index,documents)
    finally:
        index.cleanup()
    elapsed = perf_counter()-started
    spark.conf.set("batch.country",m["countries"][0])
    spark.conf.set("batch.year",m["periods"][0][:4])
    spark.conf.set("batch.month",m["periods"][0][-2:])
    plans = {}
    for label in ("full","full_project","selective","selective_project"):
        with timer.stage(label):
            plans[label] = measure_query(aq,label)
    result = dict(sandbox=trial, mode=mode, ordinal=number, synthetic=m["synthetic"],
                  files=files, hashes=hashes, quality=quality, station_counts=station_counts,
                  aq=n, weather=w, join=matches, baseline=baseline_rows, eligible=eligible,
                  documents=len(documents), hourly_stats=stats, times=timer.times,
                  pipeline_seconds=round(elapsed,4), plans=plans, resources=timer.metrics())
    print("PASS",trial,mode,"AQ",n,"WX",w,"join",matches,"baseline",baseline_rows,
          "eligible",eligible,"ES",len(documents),"seconds",round(elapsed,3),flush=True)
    return result


if __name__=="__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("name")
    cli.add_argument("--repeat",type=int,default=1,choices=range(1,6))
    cli.add_argument("--compare",action="store_true")
    cli.add_argument("--replay",action="store_true")
    args = cli.parse_args()
    folder = Path("/tmp")/args.name
    spark = hourly_job.session()
    results = []
    try:
        for rep in range(args.repeat):
            modes = ["legacy","routed"] if args.compare else ["routed"]
            for mode in (modes[::-1] if rep%2 else modes):
                row = execute(spark,folder,args.name,len(results)+1,mode,args.replay)
                if results:
                    for key in ("hashes","quality","station_counts","join","baseline","eligible","documents"):
                        require(row[key]==results[0][key],"non-equivalent "+key)
                results.append(row)
                (folder/"results.json").write_text(json.dumps(results,indent=2))
    finally:
        spark.stop()
