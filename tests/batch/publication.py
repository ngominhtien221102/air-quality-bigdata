import json
import sys
from pathlib import Path
from unittest.mock import patch

import baseline
from publish_baseline import Publisher, encode

spark = baseline.session()
spark.sparkContext.setLogLevel("ERROR")
p = Publisher(spark, sys.argv[1])
scope = dict(start="2024-01-01", end="2024-04-01",
             counts={sid:[91]*24 for sid in ("VN-HN-001","VN-DN-001","VN-HCM-001","VN-HP-001","VN-CT-001")})


def reject(scope, message, confirm=True):
    try:
        p.publish(scope, confirm)
        raise AssertionError("unsafe publication")
    except ValueError as exc:
        assert message in str(exc), str(exc)
        print("PASS blocked", exc)


draft = Path(sys.argv[2] + ".proposal")
p.propose(p.base + "/quarter", scope["start"], scope["end"], draft)
proposal = json.loads(draft.read_text())
assert proposal["scope"] == scope
reject(proposal, "independent")
reject(scope, "confirm", False)
p.publish(scope, True)
before = p.read(p.target)
from pyspark.sql import functions as F
for fraction in ("000000", "123400", "120000", "000001"):
    stamp = "2024-01-01 00:00:00." + fraction
    frame = spark.read.parquet(p.target).withColumn("updated_at", F.lit(stamp).cast("timestamp"))
    assert encode(frame, scope).decode().splitlines()[1].endswith(stamp)
print("PASS UTC microseconds and trailing zeros")
reject(dict(scope, start="2024-02-01", end="2024-05-02"), "reduced")
reject(dict(scope, start="2024-02-01"), "reduced")
reject(dict(scope, counts={"VN-HN-001":[91]*24}), "reduced")
reject(dict(scope, counts={**scope["counts"], "VN-HN-001":[92]*24}), "unexpected key")
assert before == p.read(p.target)
move = p.move


def fail_stage(src, dst):
    if "/stage/" in src:
        raise IOError("test rename")
    move(src, dst)


with patch.object(p, "move", fail_stage):
    try:
        p.publish(scope, True)
        raise AssertionError("expected failure")
    except IOError as exc:
        assert str(exc) == "test rename"
assert p.read(p.target) == before
print("PASS restored exact previous snapshot")
p.publish(scope, True)
assert p.read(p.target)[0]["run"] != before[0]["run"]
backups = p.fs.listStatus(p.path(p.archive + "/backup"))
assert any(p.read(f.getPath().toString()) == before for f in backups)
print("PASS replacement, retained backup")
p.export(sys.argv[2])
Path(sys.argv[2], "approved.json").write_text(json.dumps(scope))
