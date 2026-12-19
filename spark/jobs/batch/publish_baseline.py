"""Build, validate and publish a full AQ baseline, or export the published dataset."""
import argparse
import csv
import hashlib
import io
import json
import re
import uuid
from datetime import date
from pathlib import Path

import baseline
from baseline_scope import COLUMNS, expected, guard, validate, utc_stamp

ROOT = "hdfs://namenode:9000/data"
TYPES = ["string", "smallint", "double", "double", "double", "int", "timestamp"]


def encode(frame, scope, legacy=False):
    if frame.dtypes != list(zip(COLUMNS, TYPES)):
        raise ValueError("wrong baseline schema")
    rows = frame.selectExpr(*COLUMNS[:-1], "cast(updated_at as string)").orderBy(*baseline.KEY).collect()
    validate(scope, rows)
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(COLUMNS)
    for row in rows:
        writer.writerow(row if legacy else (*row[:-1], utc_stamp(row[-1])))
    return buf.getvalue().encode()


class Publisher:
    def __init__(self, spark, sandbox=None):
        if sandbox is not None and not re.fullmatch("[a-z0-9_-]+", sandbox):
            raise ValueError("invalid sandbox")
        self.spark = spark
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        sc = spark.sparkContext
        self.path = sc._jvm.org.apache.hadoop.fs.Path
        self.fs = self.path(ROOT).getFileSystem(sc._jsc.hadoopConfiguration())
        self.base = ROOT + ("/batch-tests/" + sandbox if sandbox else "")
        self.target = self.base + "/parquet/baseline"
        self.archive = self.base + "/batch/baseline"

    def move(self, src, dst):
        self.fs.mkdirs(self.path(dst).getParent())
        if self.fs.exists(self.path(dst)) or not self.fs.rename(self.path(src), self.path(dst)):
            raise IOError(dst)

    def read(self, folder):
        stream = self.fs.open(self.path(folder + "/_manifest.json"))
        try:
            manifest = json.loads(stream.readLine())
        finally:
            stream.close()
        frame = self.spark.read.parquet(folder)
        payload = encode(frame, manifest["scope"])
        if hashlib.sha256(payload).hexdigest() != manifest["sha256"]:
            legacy = encode(frame, manifest["scope"], legacy=True)
            if hashlib.sha256(legacy).hexdigest() != manifest["sha256"]:
                raise ValueError("invalid snapshot digest")
            manifest["sha256"] = hashlib.sha256(payload).hexdigest()
        return manifest, payload

    def publish(self, scope, confirm=False):
        if not confirm:
            raise ValueError("must confirm complete historical scope and coverage")
        expected(scope)
        exists = self.fs.exists(self.path(self.target))
        if exists:
            guard(self.read(self.target)[0]["scope"], scope)
        run = uuid.uuid4().hex
        snapshot = self.archive + "/snapshots/" + run
        stage = self.archive + "/stage/" + run
        backup = self.archive + "/backup/" + run
        print("snapshot", snapshot, "stage", stage, "backup", backup, flush=True)
        frame = baseline.run(self.spark, self.base + "/parquet/aq", snapshot, None,
                             date.fromisoformat(scope["start"]), date.fromisoformat(scope["end"]))
        payload = encode(frame, scope)
        manifest = dict(scope=scope, sha256=hashlib.sha256(payload).hexdigest(), run=run,
                        origin=self.base)
        frame.write.parquet(stage)
        for folder in (snapshot, stage):
            out = self.fs.create(self.path(folder + "/_manifest.json"), False)
            try:
                out.write(bytearray(json.dumps(manifest).encode()))
            finally:
                out.close()
        if self.read(stage) != (manifest, payload):
            raise ValueError("invalid staging")
        if exists:
            self.move(self.target, backup)
        try:
            self.move(stage, self.target)
        except Exception:
            if exists and not self.fs.exists(self.path(self.target)):
                self.move(backup, self.target)
            raise
        print("published", self.target, run)

    def propose(self, snapshot, start, end, output):
        frame = self.spark.read.parquet(snapshot)
        counts = {}
        for sid, hour, n in frame.select(*baseline.KEY, "sample_count").collect():
            if hour is None or not 0 <= hour < 24:
                raise ValueError("invalid hour")
            counts.setdefault(sid, [0] * 24)[hour] = n
        scope = dict(start=start, end=end, counts=counts)
        encode(frame, scope)
        with Path(output).open("x", encoding="utf8") as stream:
            json.dump(dict(status="PROPOSED", snapshot=snapshot, scope=scope), stream, indent=2)
        print("PROPOSED only, independently verify dates, stations and counts")

    def export(self, directory):
        manifest, payload = self.read(self.target)
        if manifest["origin"] != self.base:
            raise ValueError("unexpected snapshot origin")
        folder = Path(directory)
        folder.mkdir(parents=True, exist_ok=False)
        (folder / "baseline.csv").write_bytes(payload)
        (folder / "manifest.json").write_text(json.dumps(manifest))
        print("exported", manifest["run"], directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sandbox")
    sub = parser.add_subparsers(dest="action", required=True)
    publish = sub.add_parser("publish")
    publish.add_argument("--approved-scope", required=True, type=Path)
    publish.add_argument("--confirm-complete", action="store_true", required=True)
    sub.add_parser("export").add_argument("directory")
    proposal = sub.add_parser("propose-scope")
    for name in ("snapshot", "start", "end", "output"):
        proposal.add_argument("--" + name, required=True)
    args = parser.parse_args()
    publisher = Publisher(baseline.session(), args.sandbox)
    if args.action == "publish":
        publisher.publish(json.loads(args.approved_scope.read_text(encoding="utf-8-sig")), args.confirm_complete)
    elif args.action == "propose-scope":
        publisher.propose(args.snapshot, args.start, args.end, args.output)
    else:
        publisher.export(args.directory)
