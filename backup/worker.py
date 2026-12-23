"""Runs inside the project's Docker network for backup.py: copies HDFS, Elasticsearch and Kibana data.

Standard library only (plain python:3.12-alpine image). /staging is the backup working copy,
/restored an unpacked backup, /es-snapshots the folder that Elasticsearch may write snapshots to.
"""
import argparse
import base64
import hashlib
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HDFS = "http://namenode:9870/webhdfs/v1"
ES = "http://elasticsearch:9200"
KIBANA = "http://kibana:5601"
STAGING = Path("/staging")
RESTORED = Path("/restored/staging")
SNAPSHOT_ROOT = Path("/es-snapshots")
ES_USER = 1000
REPOSITORY = "aq_backup"
CHUNK = 1 << 20
KIBANA_TYPES = ["dashboard", "index-pattern", "search", "visualization", "lens", "map", "tag"]


def fail(message):
    sys.exit("ERROR: " + message)


# ---------------------------------------------------------------- HDFS over WebHDFS
def hdfs_url(path, op, **params):
    return f"{HDFS}{urllib.parse.quote(path)}?" + urllib.parse.urlencode({"op": op, "user.name": "root", **params})


def hdfs(method, path, op, **params):
    request = urllib.request.Request(hdfs_url(path, op, **params), method=method)
    with urllib.request.urlopen(request, timeout=60) as response:
        body = response.read()
    return json.loads(body) if body else {}


def hdfs_exists(path):
    try:
        return hdfs("GET", path, "GETFILESTATUS")["FileStatus"]
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def hdfs_rename(old, new):
    if not hdfs("PUT", old, "RENAME", destination=new)["boolean"]:
        fail(f"HDFS refused to rename {old} to {new}")


def walk(path):
    """Yield (path, size, modification time) of every file under path."""
    for item in hdfs("GET", path, "LISTSTATUS")["FileStatuses"]["FileStatus"]:
        child = f"{path.rstrip('/')}/{item['pathSuffix']}"
        if item["type"] == "DIRECTORY":
            yield from walk(child)
        else:
            yield child, item["length"], item["modificationTime"]


def read_digest(path, output=None):
    digest, size = hashlib.sha256(), 0
    with urllib.request.urlopen(hdfs_url(path, "OPEN"), timeout=120) as response:
        while chunk := response.read(CHUNK):
            digest.update(chunk)
            size += len(chunk)
            if output:
                output.write(chunk)
    return size, digest.hexdigest()


def file_digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def pull_hdfs(args):
    """Refresh /staging/hdfs. An HDFS snapshot keeps the source still while jobs go on writing.

    Files already in the working copy are checked again, so a damaged one is fetched anew.
    """
    index_file = STAGING / "hdfs-files.json"
    old = json.loads(index_file.read_text()) if index_file.exists() else {}
    excluded = [p.rstrip("/") for p in args.exclude.split(",") if p.strip()]
    snapshot = "aq-backup-" + uuid.uuid4().hex[:8]
    new, todo, taken = {}, [], []
    try:
        for root in (p.strip().rstrip("/") for p in args.paths.split(",") if p.strip()):
            if not hdfs_exists(root):
                print(f"HDFS: {root} does not exist, skipped")
                continue
            hdfs("PUT", root, "ALLOWSNAPSHOT")
            hdfs("PUT", root, "CREATESNAPSHOT", snapshotname=snapshot)
            taken.append(root)
            frozen = f"{root}/.snapshot/{snapshot}"
            for source, size, modified in walk(frozen):
                path = root + source[len(frozen):]
                if any(path == e or path.startswith(e + "/") for e in excluded):
                    continue
                known, local = old.get(path), STAGING / "hdfs" / path.lstrip("/")
                if known and known[:2] == [size, modified] and local.is_file() and file_digest(local) == known[2]:
                    new[path] = known
                else:
                    todo.append((path, source, size, modified))
        before, after = sum(v[0] for v in old.values()), sum(v[0] for v in new.values()) + sum(t[2] for t in todo)
        if after < before / 2 and os.environ.get("BACKUP_ALLOW_SHRINK") != "1":
            fail(f"HDFS data shrank from {before} to {after} bytes since the last backup. If that is intended, "
                 "run once with BACKUP_ALLOW_SHRINK=1.")

        def copy(job):
            path, source, size, modified = job
            local = STAGING / "hdfs" / path.lstrip("/")
            local.parent.mkdir(parents=True, exist_ok=True)
            partial = local.with_name(local.name + ".partial")
            with partial.open("wb") as output:
                got, digest = read_digest(source, output)
            if got != size:
                raise IOError(f"{path}: expected {size} bytes, got {got}")
            partial.replace(local)
            return path, [size, modified, digest]

        with ThreadPoolExecutor(4) as pool:
            new.update(pool.map(copy, todo))
    finally:
        for root in taken:
            hdfs("DELETE", root, "DELETESNAPSHOT", snapshotname=snapshot)
    keep = {STAGING / "hdfs" / path.lstrip("/") for path in new}
    for local in sorted((STAGING / "hdfs").rglob("*"), reverse=True) if (STAGING / "hdfs").exists() else []:
        if local.is_file() and local not in keep:
            local.unlink()
        elif local.is_dir() and not any(local.iterdir()):
            local.rmdir()
    index_file.write_text(json.dumps(new))
    print(f"HDFS: {len(new)} files, {after / 1e6:.1f} MB ({len(todo)} new or changed)")


def upload(local, target):
    request = urllib.request.Request(hdfs_url(target, "CREATE", overwrite="false"), method="PUT")
    try:
        urllib.request.urlopen(request, timeout=60)
        raise IOError("NameNode did not redirect to a DataNode")
    except urllib.error.HTTPError as exc:
        if exc.code != 307:
            raise
        location = exc.headers["Location"]
    with local.open("rb") as body:
        request = urllib.request.Request(location, body, {"Content-Type": "application/octet-stream",
                                                          "Content-Length": str(local.stat().st_size)}, method="PUT")
        with urllib.request.urlopen(request, timeout=600):
            pass


def push_hdfs(args):
    files = json.loads((RESTORED / "hdfs-files.json").read_text())
    prefix = args.target.rstrip("/")
    roots = sorted({"/" + path.split("/")[1] for path in files})
    stamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    for root in roots:
        if hdfs_exists(prefix + root):
            if not args.overwrite:
                fail(f"{prefix + root} already exists in HDFS. Mixing old and new files would duplicate rows. "
                     "Use --target /some-folder, or --overwrite to move the current folder aside first.")
            hdfs_rename(prefix + root, f"{prefix}{root}.before-restore-{stamp}")
            print(f"moved the current {prefix + root} to {prefix}{root}.before-restore-{stamp}")

    def send(item):
        path, (size, _modified, digest) = item
        upload(RESTORED / "hdfs" / path.lstrip("/"), prefix + path)
        if read_digest(prefix + path) != (size, digest):
            raise IOError(f"{prefix + path} differs from the backup")

    try:
        with ThreadPoolExecutor(4) as pool:
            for _ in pool.map(send, files.items()):
                pass
        print(f"HDFS: OK, {len(files)} files, {sum(v[0] for v in files.values()) / 1e6:.1f} MB, all checksums match")
    finally:
        if args.verify_and_delete:
            assert prefix.startswith("/restore-drill-")
            hdfs("DELETE", prefix, "DELETE", recursive="true")


# ---------------------------------------------------------------- Elasticsearch and Kibana
def call(method, url, body=None, content_type="application/json", raw=False):
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    auth = base64.b64encode(("elastic:" + os.environ["ELASTIC_PASSWORD"]).encode()).decode()
    request = urllib.request.Request(url, data, {"Authorization": "Basic " + auth, "Content-Type": content_type,
                                                 "kbn-xsrf": "backup"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=1800) as response:
            content = response.read()
    except urllib.error.HTTPError as exc:
        fail(f"{method} {url.split('?')[0]}: HTTP {exc.code} {exc.read().decode('utf-8', 'replace')[:500]}")
    return content if raw else json.loads(content)


def counts(pattern):
    call("POST", f"{ES}/{pattern}/_refresh?ignore_unavailable=true")
    names = call("GET", f"{ES}/_cat/indices/{pattern}?format=json&h=index")
    return {n["index"]: call("GET", f"{ES}/{n['index']}/_count")["count"] for n in names}


def dump_elastic(args):
    call("PUT", f"{ES}/_snapshot/{REPOSITORY}", {"type": "fs", "settings": {"location": "repo"}})
    before = counts(args.indices)
    name = "aq-" + args.id
    result = call("PUT", f"{ES}/_snapshot/{REPOSITORY}/{name}?wait_for_completion=true",
                  {"indices": args.indices, "ignore_unavailable": True, "include_global_state": False})["snapshot"]
    if result["state"] != "SUCCESS":
        fail(f"Elasticsearch snapshot ended as {result['state']}: {result.get('failures')}")
    after = counts(args.indices)
    # restic keeps the history, so Elasticsearch itself only needs the newest snapshot.
    for old in call("GET", f"{ES}/_snapshot/{REPOSITORY}/aq-*")["snapshots"]:
        if old["snapshot"] != name:
            call("DELETE", f"{ES}/_snapshot/{REPOSITORY}/{old['snapshot']}")
    saved = {index: [before.get(index, 0), after.get(index, 0)] for index in result["indices"]}
    (STAGING / "elastic.json").write_text(json.dumps({"snapshot": name, "indices": saved}))
    print(f"Elasticsearch: {len(saved)} indices, {sum(a for _, a in saved.values())} documents")
    objects = call("POST", f"{KIBANA}/api/saved_objects/_export",
                   {"type": KIBANA_TYPES, "includeReferencesDeep": True}, raw=True)
    (STAGING / "kibana.ndjson").write_bytes(objects)
    print(f"Kibana: {len(kibana_objects(objects))} saved objects")


def kibana_objects(content):
    return [item for item in map(json.loads, content.splitlines()) if "type" in item]


def restore_elastic(prefix, indices="*"):
    """Restore from the unpacked backup through a temporary repository, so the live one is never touched."""
    saved = json.loads((RESTORED / "elastic.json").read_text())
    if not saved["indices"]:
        print("Elasticsearch: no indices in this backup")
        return saved, []
    name = "aq_restore_" + uuid.uuid4().hex[:8]
    folder = SNAPSHOT_ROOT / name
    shutil.copytree(RESTORED.parent / "es-snapshots" / "repo", folder)
    for path in [folder, *folder.rglob("*")]:
        os.chown(path, ES_USER, 0)
    # Dashboards read the hourly averages through an alias. It comes back only if that cannot mix two versions.
    aliases = not prefix and not call("GET", f"{ES}/_cat/aliases/aqi_batch_hourly?format=json")
    try:
        call("PUT", f"{ES}/_snapshot/{name}", {"type": "fs", "settings": {"location": name, "readonly": True}})
        result = call("POST", f"{ES}/_snapshot/{name}/{saved['snapshot']}/_restore?wait_for_completion=true",
                      {"indices": indices, "include_global_state": False, "include_aliases": aliases,
                       "rename_pattern": "(.+)", "rename_replacement": prefix + "$1"})["snapshot"]
        if result["shards"]["failed"]:
            fail(f"{result['shards']['failed']} Elasticsearch shards were not restored")
        print(f"Elasticsearch: restored {', '.join(result['indices'])}")
        if not prefix and not aliases:
            print("Elasticsearch: the alias aqi_batch_hourly still points to the version that was already there")
        return saved, result["indices"]
    finally:
        call("DELETE", f"{ES}/_snapshot/{name}")
        shutil.rmtree(folder)


def drill_elastic(_args):
    prefix = "restore-drill-" + uuid.uuid4().hex[:8] + "-"
    try:
        saved, _ = restore_elastic(prefix)
        restored = counts(prefix + "*") if saved["indices"] else {}
        for index, (low, high) in saved["indices"].items():
            got = restored.get(prefix + index)
            if got is None or not low <= got <= high:
                fail(f"Elasticsearch index {index}: restored {got} documents, expected {low} to {high}")
        print(f"Elasticsearch: OK, {len(restored)} indices, {sum(restored.values())} documents")
    finally:
        for item in call("GET", f"{ES}/_cat/indices/{prefix}*?format=json&h=index"):
            call("DELETE", f"{ES}/{item['index']}")
    objects = kibana_objects((RESTORED / "kibana.ndjson").read_bytes())
    print(f"Kibana: OK, {len(objects)} saved objects can be read "
          f"({sum(o['type'] == 'dashboard' for o in objects)} dashboards)")


def restore_kibana(args):
    boundary = uuid.uuid4().hex
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="kibana.ndjson"\r\n'
            "Content-Type: application/ndjson\r\n\r\n").encode() + (RESTORED / "kibana.ndjson").read_bytes() \
        + f"\r\n--{boundary}--\r\n".encode()
    result = call("POST", f"{KIBANA}/api/saved_objects/_import?overwrite={str(args.overwrite).lower()}", body,
                  f"multipart/form-data; boundary={boundary}")
    if not result["success"]:
        kinds = sorted({e["error"]["type"] for e in result.get("errors", [])})
        fail(f"{len(result.get('errors', []))} objects were not imported ({', '.join(kinds)}). "
             "Use --overwrite to replace objects that already exist.")
    print(f"Kibana: imported {result['successCount']} saved objects")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    pull = sub.add_parser("pull-hdfs")
    pull.add_argument("--paths", required=True)
    pull.add_argument("--exclude", default="")
    pull.set_defaults(handler=pull_hdfs)
    push = sub.add_parser("push-hdfs")
    push.add_argument("--target", required=True)
    push.add_argument("--overwrite", action="store_true")
    push.add_argument("--verify-and-delete", action="store_true")
    push.set_defaults(handler=push_hdfs)
    dump = sub.add_parser("dump-elastic")
    dump.add_argument("--indices", required=True)
    dump.add_argument("--id", required=True)
    dump.set_defaults(handler=dump_elastic)
    restore = sub.add_parser("restore-elastic")
    restore.add_argument("--prefix", default="")
    restore.add_argument("--indices", default="*")
    restore.set_defaults(handler=lambda a: restore_elastic(a.prefix, a.indices))
    sub.add_parser("drill-elastic").set_defaults(handler=drill_elastic)
    kibana = sub.add_parser("restore-kibana")
    kibana.add_argument("--overwrite", action="store_true")
    kibana.set_defaults(handler=restore_kibana)
    args = parser.parse_args()
    args.handler(args)


if __name__ == "__main__":
    main()
