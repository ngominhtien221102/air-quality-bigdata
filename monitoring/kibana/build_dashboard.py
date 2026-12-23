"""Generate dashboard.ndjson, the "Air Quality - Operations" dashboard for Kibana 8.17.

Edit the panels here, run `python monitoring/kibana/build_dashboard.py`, then
`docker compose up -d --force-recreate ops-init` to import the result.
"""
import json
from pathlib import Path

# Saved object formats of Kibana 8.17. Without them the import runs every migration since Kibana 6 and fails.
VERSIONS = {"dashboard": "10.2.0", "search": "10.5.0", "index-pattern": "8.0.0"}
METRICS, WARNINGS, LOGS = "ops-metrics", "ops-warnings", "ops-logs"


def number(label, operation, field, where=None, decimals=0, suffix=""):
    column = {"label": label, "customLabel": True, "dataType": "number", "operationType": operation, "scale": "ratio",
              "sourceField": field, "isBucketed": False,
              "filter": {"query": where or f'"{field}": *', "language": "kuery"},
              "params": {"format": {"id": "number", "params": {"decimals": decimals, "suffix": suffix}}}}
    if operation == "last_value":
        column["params"]["sortField"] = "@timestamp"
    return column


def newest(label, field, where):
    return {"label": label, "customLabel": True, "dataType": "date", "operationType": "max", "scale": "ratio",
            "sourceField": field, "isBucketed": False, "filter": {"query": where, "language": "kuery"}, "params": {}}


def top(label, field, size=10, order="value"):
    order_by = {"type": "column", "columnId": order} if order != "alphabetical" else {"type": "alphabetical"}
    return {"label": label, "customLabel": True, "dataType": "string", "operationType": "terms", "scale": "ordinal",
            "sourceField": field, "isBucketed": True,
            "params": {"size": size, "orderBy": order_by, "orderDirection": "asc" if order == "alphabetical" else "desc",
                       "otherBucket": False, "missingBucket": False, "parentFormat": {"id": "terms"}}}


TIME = {"label": "Time", "customLabel": True, "dataType": "date", "operationType": "date_histogram",
        "sourceField": "@timestamp", "isBucketed": True, "scale": "interval",
        "params": {"interval": "auto", "includeEmptyRows": True, "dropPartials": False}}


def lens(title, kind, columns, visualization, query=""):
    return {"title": title, "visualizationType": kind, "type": "lens",
            "references": [{"type": "index-pattern", "id": METRICS, "name": "indexpattern-datasource-layer-layer"}],
            "state": {"visualization": visualization, "query": {"query": query, "language": "kuery"}, "filters": [],
                      "datasourceStates": {"formBased": {"layers": {"layer": {
                          "columnOrder": list(columns), "columns": columns, "incompleteColumns": {}}}}},
                      "internalReferences": [], "adHocDataViews": {}}}


def big_number(title, column, subtitle):
    return lens(title, "lnsMetric", {"value": column},
                {"layerId": "layer", "layerType": "data", "metricAccessor": "value", "subtitle": subtitle})


def chart(title, value, split, kind="line", split_size=8):
    columns = {"time": TIME, "split": top(split[0], split[1], split_size), "value": value}
    return lens(title, "lnsXY", columns, {
        "legend": {"isVisible": True, "position": "right"}, "valueLabels": "hide", "preferredSeriesType": kind,
        "fittingFunction": "Linear", "axisTitlesVisibilitySettings": {"x": False, "yLeft": False, "yRight": False},
        "layers": [{"layerId": "layer", "layerType": "data", "seriesType": kind, "xAccessor": "time",
                    "splitAccessor": "split", "accessors": ["value"]}]})


def table(title, columns):
    return lens(title, "lnsDatatable", columns, {
        "layerId": "layer", "layerType": "data", "columns": [{"columnId": name} for name in columns],
        "paging": {"enabled": True, "size": 10}})


def search(identifier, title, view, columns, query=""):
    return {"type": "search", "id": identifier, "references": [
        {"type": "index-pattern", "id": view, "name": "kibanaSavedObjectMeta.searchSourceJSON.index"}],
        "attributes": {"title": title, "columns": columns, "sort": [["@timestamp", "desc"]], "kibanaSavedObjectMeta": {
            "searchSourceJSON": json.dumps({"query": {"query": query, "language": "kuery"}, "filter": [],
                                            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}}}


def data_view(identifier, pattern, name):
    return {"type": "index-pattern", "id": identifier, "references": [],
            "attributes": {"title": pattern, "name": name, "timeFieldName": "@timestamp", "allowNoIndex": True}}


m = "metrics."
PANELS = [  # (width of 48, height, panel)
    (12, 7, big_number("Stream lag", number("messages behind Kafka", "last_value", m + "aq.stream.offsets_behind"),
                       "Speed layer, newest report")),
    (12, 7, big_number("HDFS free space", number("free", "last_value", m + "aq.hdfs.free_percent", decimals=1,
                                                 suffix="%"), "Warning below 10%")),
    (12, 7, big_number("Project drive free space", number("free", "last_value", m + "aq.host.disk_free_percent",
                                                          decimals=1, suffix="%"), "Warning below 10%")),
    (12, 7, big_number("Last good backup", newest("finished", "@timestamp", f'"{m}aq.backup.success": 1'),
                       "In the last 14 days")),
    (24, 11, chart("Records read by the speed layer, by result",
                   number("Records", "sum", m + "aq.stream.records"), ("Result", "attributes.reason"), "bar_stacked")),
    (24, 11, chart("Stream lag (messages behind Kafka)",
                   number("Messages behind", "max", m + "aq.stream.offsets_behind"), ("Query", "attributes.query"))),
    (24, 11, chart("Container memory (% of its limit)",
                   number("Memory", "max", m + "container.memory.percent", decimals=1, suffix="%"),
                   ("Container", "resource.attributes.container.name"), split_size=15)),
    (24, 11, chart("Container CPU (100% = one core)",
                   number("CPU", "average", m + "container.cpu.utilization", decimals=0, suffix="%"),
                   ("Container", "resource.attributes.container.name"), split_size=15)),
    (16, 11, table("Services (1 = answering)", {
        "name": top("Service", "attributes.http.url", 20, "alphabetical"),
        "value": number("Up", "last_value", m + "httpcheck.status",
                        f'"{m}httpcheck.status": * and attributes.http.status_class: "2xx"')})),
    (16, 11, table("Hours since the newest reading, by station", {
        "name": top("Station", "attributes.station", 50), "value": number(
            "Hours", "last_value", m + "aq.station.data_age_hours", decimals=1)})),
    (16, 11, table("Batch jobs, last 14 days (1 = succeeded)", {
        "name": top("Job", "attributes.job", 20, "alphabetical"),
        "value": number("Last result", "last_value", m + "aq.batch.success"),
        "time": number("Seconds", "last_value", m + "aq.batch.seconds")})),
    (24, 12, "ops-warnings-list"),
    (24, 12, "ops-errors-list"),
]


# These happen about once a day, so they keep their own time range.
DAILY = {"Last good backup", "Batch jobs, last 14 days (1 = succeeded)"}


def dashboard():
    panels, references, x, y, row = [], [], 0, 0, 0
    for i, (width, height, content) in enumerate(PANELS, 1):
        if x + width > 48:
            x, y, row = 0, y + row, 0
        key, grid = f"p{i}", {"x": x, "y": y, "w": width, "h": height, "i": f"p{i}"}
        x, row = x + width, max(row, height)
        if isinstance(content, str):
            panels.append({"type": "search", "version": "8.17.4", "panelIndex": key, "gridData": grid, "panelRefName": f"panel_{key}",
                           "embeddableConfig": {}})
            references.append({"type": "search", "id": content, "name": f"{key}:panel_{key}"})
        else:
            panels.append({"type": "lens", "version": "8.17.4", "panelIndex": key, "gridData": grid, "title": content["title"],
                           "embeddableConfig": {"attributes": content, **(
                               {"timeRange": {"from": "now-14d", "to": "now"}} if content["title"] in DAILY else {})}})
            references += [{**r, "name": f"{key}:{r['name']}"} for r in content["references"]]
    return {"type": "dashboard", "id": "ops-dashboard", "references": references, "attributes": {
        "title": "Air Quality - Operations", "description": "Health of the pipeline, from OpenTelemetry",
        "timeRestore": True, "timeFrom": "now-6h", "timeTo": "now", "refreshInterval": {"pause": False, "value": 60000},
        "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}), "panelsJSON": json.dumps(panels),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": []})}}}


OBJECTS = [
    data_view(METRICS, "metrics-*.otel-*", "Operations metrics"),
    data_view(WARNINGS, "ops-alerts", "Operations warnings"),
    data_view(LOGS, "logs-*.otel-*", "Operations logs"),
    search("ops-warnings-list", "Warnings sent", WARNINGS, ["state", "rule", "message"]),
    search("ops-errors-list", "Errors in logs", LOGS,
           ["resource.attributes.service.name", "attributes.container.name", "body.text"], "severity_number >= 17"),
    dashboard(),
]

if __name__ == "__main__":
    target = Path(__file__).with_name("dashboard.ndjson")
    for item in OBJECTS:
        item.update(coreMigrationVersion="8.8.0", typeMigrationVersion=VERSIONS[item["type"]])
    target.write_text("".join(json.dumps(o, separators=(",", ":")) + "\n" for o in OBJECTS), encoding="utf-8")
    print(f"wrote {target} ({len(PANELS)} panels)")
