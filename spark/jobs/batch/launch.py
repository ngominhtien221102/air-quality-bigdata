"""Host launcher. Docker targets and sandbox names cannot be supplied by the dataset."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from urllib.request import urlopen
import uuid
from zipfile import ZipFile

import bundle
from load_baseline import prepare

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parents[2])]
from ingestion.fetch_realtime_api import load_env_file  # noqa: E402
from otel_lite import Telemetry  # noqa: E402

MASTER = "aq-spark-master"


def command(stage, args, capture=False):
    start = perf_counter()
    print(stage, flush=True)
    with (work/"stdout.log").open("ab") as stdout, (work/"stderr.log").open("ab") as stderr:
        result = subprocess.run(args, stdout=subprocess.PIPE if capture else stdout, stderr=stderr)
    status = dict(stage=stage,exit=result.returncode,seconds=round(perf_counter()-start,4))
    with (work/"commands.jsonl").open("a") as f:
        print(json.dumps(status),file=f)
    if result.returncode:
        raise RuntimeError(f"{stage} failed ({result.returncode})")
    return result.stdout.decode().strip() if capture else None


def docker(stage,*args,capture=False):
    return command(stage,["docker",*args],capture)


def postgres(output, fixture):
    """Isolated local verification, no host database connection or production CLI."""
    name = "pg-"+output.name
    def psql(*args,capture=False):
        return docker("isolated-psql","exec","-w","/tmp",name,"psql","-X","-U","postgres",
                      "-v","ON_ERROR_STOP=1","-At",*args,capture=capture)
    start = perf_counter()
    docker("start-pg","run","--rm","-d","--network","none","--name",name,
           "-e","POSTGRES_HOST_AUTH_METHOD=trust","postgres:16-alpine")
    try:
        with TemporaryDirectory() as tmp:
            prepare(output,fixture,Path(tmp))
            docker("copy-input","cp",tmp+"/.",name+":/tmp/")
        docker("copy-schema","cp",str(bundle.ROOT/"sql/init_tables.sql"),name+":/tmp/init.sql")
        docker("ready","exec",name,"sh","-c",
               "for i in $(seq 1 60); do grep -qx postgres /proc/1/comm && pg_isready -q -U postgres && exit 0; sleep 1; done; exit 1")
        psql("-f","init.sql")
        psql("-f","load.sql")
        with TemporaryDirectory() as tmp:
            prepare(output,fixture,Path(tmp),output,fixture)
            docker("copy-replay","cp",tmp+"/.",name+":/tmp/")
        psql("-f","load.sql")
        result = psql("-c","select count(*),sum(sample_count) from station_baseline",capture=True)
        if result != f"{len(bundle.expected(fixture))}|{sum(bundle.expected(fixture).values())}":
            raise RuntimeError("PostgreSQL replay mismatch")
        print("PASS isolated PG",result,flush=True)
    finally:
        docker("stop-pg","stop","-t","5",name)
    return round(perf_counter()-start,4)


def run():
    if not (bundle.ROOT/"sql/init_tables.sql").is_file():
        raise RuntimeError("incomplete checkout")
    docker("images","image","inspect","--format","{{.Id}}","postgres:16-alpine")
    docker("HDFS","exec","aq-namenode","hdfs","dfs","-df","-h","/")
    docker("ES","exec","-e","PYTHONPATH=/opt/spark-jobs",MASTER,"python3","/opt/spark-jobs/batch/hourly_es.py")
    bundle.build(work,args.config,args.cache,args.archive,args.config is None)
    remote = "/tmp/"+work.name
    with ZipFile(work/"code.zip","w") as z:
        for filename in ("__init__.py","normalizer.py","stations_catalog.py"):
            z.write(bundle.ROOT/"ingestion"/filename,"ingestion/"+filename)
        z.write(HERE.parent/"es_sink.py","es_sink.py")
        for module in ("job","weather_core","weather_job","baseline","baseline_scope","publish_baseline",
                       "hourly","hourly_document","hourly_es","hourly_job"):
            z.write(HERE/(module+".py"),module+".py")
    docker("create-work","exec",MASTER,"mkdir",remote)
    for file in ("raw.zip","code.zip"):
        docker("copy-"+file,"cp",str(work/file),MASTER+":"+remote+"/")
    with urlopen("http://127.0.0.1:8080/json/",timeout=10) as response:
        state = json.load(response)
    if state["activeapps"] or state["coresused"] or state["cores"]<args.cores or state["memory"]<1024:
        raise RuntimeError("Spark busy or insufficient resources")
    extra = (["--compare"] if args.compare else []) + (["--replay"] if args.replay else [])
    docker("spark","exec",MASTER,"/opt/spark/bin/spark-submit","--master","spark://spark-master:7077",
           "--total-executor-cores",str(args.cores),"--executor-cores",str(args.cores),"--executor-memory","1g",
           "--py-files",remote+"/code.zip","/opt/spark-jobs/batch/pipeline.py",work.name,"--repeat",str(args.repeat),*extra)
    docker("results","cp",MASTER+":"+remote+"/results.json",str(work))
    results = json.loads((work/"results.json").read_text())
    scope = json.loads((work/"manifest.json").read_text())["scope"]
    for result in results:
        folder = work/result["sandbox"]
        docker("export","cp",MASTER+":"+remote+"/"+folder.name,str(work))
        result["pg_seconds"] = postgres(folder,scope)
        result["cores"] = args.cores
    (work/"results.json").write_text(json.dumps(results,indent=2))


if __name__=="__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--logs",type=Path,required=True)
    cli.add_argument("--cores",type=int,choices=[1,2],required=True)
    cli.add_argument("--repeat",type=int,choices=range(1,6),required=True)
    cli.add_argument("--config",type=Path)
    cli.add_argument("--cache",type=Path)
    cli.add_argument("--archive",type=Path)
    cli.add_argument("--compare",action="store_true")
    cli.add_argument("--replay",action="store_true")
    args = cli.parse_args()
    work = args.logs.resolve()/("batch-"+uuid.uuid4().hex)
    work.mkdir(parents=True)
    print("RUN",work,flush=True)
    start = perf_counter()
    code = 1
    try:
        run()
        code = 0
    finally:
        status = dict(exit=code,seconds=round(perf_counter()-start,4))
        (work/"status.json").write_text(json.dumps(status))
        print(status,flush=True)
        load_env_file(HERE.parents[2]/".env")  # for OTEL_EXPORTER_OTLP_ENDPOINT
        attributes = {"job":"batch-launcher"}
        Telemetry("batch").metrics([("aq.batch.success",int(code==0),attributes),
                                    ("aq.batch.seconds",status["seconds"],attributes)])
