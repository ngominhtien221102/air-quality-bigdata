"""Inventory cached ingestion files and pre-5A raw copies, without publishing anything."""
from collections import Counter, defaultdict
from pathlib import Path
import argparse
import base64
import calendar
import gzip
import hashlib
import json
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]/"spark/jobs/batch"))
from bundle import identify, FOLDERS

# Read-only WebHDFS inside the existing container. Skip outputs of this benchmark.
REMOTE = """
import urllib.request as web
import base64,json,hashlib
def get(path,op):
    return web.urlopen("http://namenode:9870/webhdfs/v1"+path+"?user.name=spark&op="+op,timeout=30).read()
def listing(path):
    return json.loads(get(path,"LISTSTATUS"))["FileStatuses"]["FileStatus"]
seen=set()
def walk(path):
    for f in listing(path):
        name=f["pathSuffix"]
        p=path+"/"+name
        if f["type"]=="DIRECTORY":
            walk(p)
        elif name.endswith((".jsonl",".csv.gz")):
            if not name.startswith(("VN_VN-", "location-")):
                print(json.dumps([p,f["length"],"fixture",""]))
                continue
            if f["length"]>2000000: raise ValueError("review larger input first")
            data=get(p,"OPEN")
            sha=hashlib.sha256(data).hexdigest()
            print(json.dumps([p,len(data),sha,"" if sha in seen else base64.b64encode(data).decode()]))
            seen.add(sha)
root="/data/batch-tests"
for item in listing(root):
    name=item["pathSuffix"]
    if item["type"]!="DIRECTORY" or name.startswith("batch-"): continue
    p=root+"/"+name
    if any(f["pathSuffix"]=="raw" for f in listing(p)): walk(p+"/raw")
"""


def inventory(inputs):
    copies = defaultdict(list)
    physical, measurements = {}, defaultdict(dict)
    skipped = Counter()
    overlaps = Counter()
    for location,kind,filename,sha,content in inputs:
        if sha == "fixture":
            skipped["files"] += 1
            skipped["bytes"] += int(content)
            continue
        copies[sha].append([location,filename])
        if sha in physical:
            continue
        if hashlib.sha256(content).hexdigest()!=sha:
            raise ValueError(filename)
        data = gzip.decompress(content) if kind=="openaq" else content
        times = []
        by_key = Counter()
        for line in data.splitlines():
            result = identify(kind,line)
            if not result:
                continue
            station, t = result
            key = (kind,station["country"],station["station_id"],t.strftime("%Y-%m"))
            stamp = t.isoformat()
            times.append(stamp)
            by_key[key] += 1
            if stamp in measurements[key]:
                overlaps["repeated_station_hours"] += 1
                overlaps["different_raw_lines"] += int(measurements[key][stamp]!=line)
            measurements[key][stamp] = line
        physical[sha] = dict(bytes=len(content),first=min(times),last=max(times),
                             observations=[[*k,v] for k,v in sorted(by_key.items())])
    for sha,paths in copies.items():
        physical[sha]["copies"]=paths
    months = []
    for key, values in sorted(measurements.items()):
        times = sorted(values)
        total = calendar.monthrange(*map(int,key[3].split("-")))[1]*24
        months.append(dict(source=key[0],country=key[1],station=key[2],month=key[3],
                           hours=len(values),first=times[0],last=times[-1],absent_hours=total-len(values)))
    return dict(files=physical,coverage=months,overlaps=overlaps,hdfs_test_files_excluded=skipped)


def inputs(args):
    for i,root in enumerate(args.paths):
        for path in sorted(root.rglob("*")):
            if not path.name.endswith((".csv.gz",".jsonl")):
                continue
            kind = "openaq" if path.name.endswith(".csv.gz") else {
                "wx":"weather","aq":"open_meteo","openmeteo_aq":"open_meteo"}[path.parent.name]
            data = path.read_bytes()
            yield "local",str(i)+"/"+path.relative_to(root).as_posix(),hashlib.sha256(data).hexdigest(),data,kind
    result = subprocess.run(["docker","exec","-i","aq-spark-master","python3","-"],input=REMOTE,
                            text=True,capture_output=True,check=True)
    for line in result.stdout.splitlines():
        path, size, sha, encoded = json.loads(line)
        kind = next((k for k,v in FOLDERS.items() if "/"+v+"/" in path),None)
        yield "hdfs",path,sha,size if sha=="fixture" else base64.b64decode(encoded),kind


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--paths",nargs="+",type=Path,required=True)
    cli.add_argument("--output",type=Path,required=True)
    args = cli.parse_args()
    report = inventory((loc,kind,name,sha,payload) for loc,name,sha,payload,kind in inputs(args))
    args.output.write_text(json.dumps(report,indent=2))
    print("unique raw files",len(report["files"]),"station-months",len(report["coverage"]),report["overlaps"])
    for label in ("local","hdfs"):
        sizes=[f["bytes"] for f in report["files"].values() for loc,_ in f["copies"] if loc==label]
        print(label,"real files",len(sizes),"bytes",sum(sizes))
