"""Writes forecast.ndjson: the Kibana dashboard "Dự báo PM2.5" (indices aqi_forecast and aqi_forecast_latest).

    python kibana/build_forecast.py
"""
import json
from pathlib import Path

from build_dashboard import FORMATS, STATION_MAP, VERSION, big_number, data_view, heatmap, lens, number, over_time, station_layer, top, xy

FORECAST, LATEST = "aq-forecast", "aq-forecast-latest"
HORIZONS = (1, 3, 6, 12, 24)
ACTUAL, ISSUED, MODEL, CAMS, LIMIT = "#343741", "#006BB4", "#79AAD9", "#CA8EAE", "#98A2B3"
REAL = "is_replay : false"                       # replays are computed afterwards, so they do not count as forecasts

VIEWS = [data_view(FORECAST, "aqi_forecast", "AQ dự báo PM2.5", "target_time"),
         data_view(LATEST, "aqi_forecast_latest", "AQ dự báo PM2.5 mới nhất")]


def table(title, view, columns):
    return lens(title, "lnsDatatable", {"a": (view, columns)}, {
        "layerId": "a", "layerType": "data", "columns": [{"columnId": name} for name in columns]})


def percent(column):
    column["params"]["format"] = {"id": "percent", "params": {"decimals": 0}}
    return column


def against_reality(h):
    lines = [("Thực tế", "pm25_actual", ACTUAL), ("Dự báo", "pm25_pred", ISSUED), ("Cận dưới 80%", "pm25_lo80", LIMIT),
             ("Cận trên 80%", "pm25_hi80", LIMIT)]
    return xy(f"PM2.5 dự báo trước {h} giờ và thực tế (trung bình các điểm đang chọn)", [
        (FORECAST, {"x": over_time("target_time"), "y": number(label, "average", field, 1, f"horizon_h : {h}")}, "line", colour)
        for label, field, colour in lines], "PM2.5 (µg/m³)")


def newest():
    chart = heatmap("Dự báo mới nhất (PM2.5, µg/m³)", LATEST, top("Mốc", "horizon", 5), top("Điểm", "station_name", 20),
                    number("PM2.5", "average", "pm25_pred"))
    chart["state"]["visualization"]["gridConfig"]["isCellLabelVisible"] = True
    return chart


def map_layer(h):
    layer = station_layer(f"h{h}", f"Dự báo {h} giờ tới", LATEST, "issued_at", "#343741", [])
    layer.update(visible=h == 24, query={"query": f"horizon_h : {h}", "language": "kuery"})
    layer["sourceDescriptor"].update(applyGlobalTime=False, tooltipProperties=[
        "station_name", "target_time", "pm25_pred", "pm25_lo80", "pm25_hi80", "p_unhealthy", "aqi_pred", "aqi_level_pred"])
    layer["style"]["properties"]["fillColor"]["options"]["field"]["name"] = "aqi_level_pred"
    return layer


FORECAST_MAP = {
    "type": "map", "id": "aq-forecast-map",
    "references": [{"type": "index-pattern", "id": LATEST, "name": f"layer_h{h}_ref"} for h in HORIZONS],
    "attributes": {**STATION_MAP["attributes"], "title": "Bản đồ dự báo theo mức AQI (chọn mốc ở danh sách lớp)",
                   "layerListJSON": json.dumps(json.loads(STATION_MAP["attributes"]["layerListJSON"])[:1]
                                               + [map_layer(h) for h in HORIZONS], ensure_ascii=False),
                   "mapStateJSON": json.dumps({**json.loads(STATION_MAP["attributes"]["mapStateJSON"]),
                                               "zoom": 4.6, "center": {"lon": 107, "lat": 16}})}}

ALERT_TABLE = {
    "type": "search", "id": "aq-forecast-alerts",
    "references": [{"type": "index-pattern", "id": LATEST, "name": "kibanaSavedObjectMeta.searchSourceJSON.index"}],
    "attributes": {"title": "Cảnh báo sắp tới: model báo PM2.5 sẽ vượt 55,5 µg/m³", "description": "",
                   "columns": ["station_name", "horizon", "target_time", "pm25_pred", "pm25_lo80", "pm25_hi80", "p_unhealthy", "issued_at"],
                   "sort": [["p_unhealthy", "desc"]], "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                       {"query": {"query": "alert_unhealthy : true", "language": "kuery"}, "filter": [],
                        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}}}

DAY_AHEAD = f"horizon_h : 24 and {REAL}"
ERRORS = [("Dự báo phát ra", "abs_error", ISSUED), ("Riêng model", "abs_error_model", MODEL), ("Riêng CAMS", "abs_error_cams", CAMS),
          ("Giữ nguyên số hiện tại", "abs_error_now", LIMIT)]
PANELS = [
    (12, 6, big_number("Điểm có cảnh báo", LATEST, number("điểm", "unique_count", "station_id", where="alert_unhealthy : true"),
                       "Sẽ vượt 55,5 µg/m³ trong 24 giờ tới")),
    (12, 6, big_number("PM2.5 dự báo cao nhất", LATEST, number("µg/m³", "max", "pm25_pred"), "Mọi điểm, 24 giờ tới")),
    (12, 6, big_number("Lệch trung bình khi báo trước 24 giờ", FORECAST, number("µg/m³", "average", "abs_error", 1, DAY_AHEAD),
                       "Chỉ tính dự báo thật, chấm sau 24 giờ")),
    (12, 6, big_number("Nếu giữ nguyên số hiện tại thì lệch", FORECAST, number("µg/m³", "average", "abs_error_now", 1, DAY_AHEAD),
                       "Cùng những giờ đó, để so")),
    (24, 18, newest()),
    (24, 18, FORECAST_MAP),
    (24, 13, against_reality(6)),
    (24, 13, against_reality(24)),
    (24, 13, xy("Sai số trung bình của các dự báo thật theo mốc", [
        (FORECAST, {"x": top("Mốc", "horizon", 5), "y": number(label, "average", field, 1, REAL)}, "bar", colour)
        for label, field, colour in ERRORS], "µg/m³")),
    (24, 13, table("Điểm của các dự báo thật (chấm sau 24 giờ)", FORECAST, {
        "h": top("Mốc", "horizon", 5), "n": number("Số dự báo đã chấm", "count", "abs_error", where=REAL),
        **{f"e{i}": number(f"{label}, µg/m³", "average", field, 2, REAL) for i, (label, field, _) in enumerate(ERRORS)},
        "inside": percent(number("Thực tế nằm trong khoảng 80%", "average", "in_range80", where=REAL))})),
    (48, 12, ALERT_TABLE),
]


def controls():
    fields = [("Miền", "region"), ("Thành phố", "city"), ("Điểm", "station_name")]
    panels = {f"f{i}": {"type": "optionsListControl", "order": i, "grow": True, "width": "medium", "explicitInput": {
        "id": f"f{i}", "fieldName": field, "title": title, "searchTechnique": "prefix", "selectedOptions": [], "enhancements": {}}}
        for i, (title, field) in enumerate(fields)}
    references = [{"type": "index-pattern", "id": LATEST, "name": f"controlGroup_f{i}:optionsListDataView"} for i in range(len(fields))]
    return {"controlStyle": "oneLine", "chainingSystem": "NONE", "showApplySelections": False,
            "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False, "ignoreTimerange": False,
                                                    "ignoreValidations": False}),
            "panelsJSON": json.dumps(panels, ensure_ascii=False)}, references


def dashboard():
    group, references = controls()
    panels, x, y, row = [], 0, 0, 0
    for i, (width, height, content) in enumerate(PANELS, 1):
        if x + width > 48:
            x, y, row = 0, y + row, 0
        key = f"fc{i}"
        panel = {"version": VERSION, "panelIndex": key, "gridData": {"x": x, "y": y, "w": width, "h": height, "i": key}}
        x, row = x + width, max(row, height)
        if "id" in content:
            panel.update(type=content["type"], panelRefName=f"panel_{key}", embeddableConfig={"enhancements": {}})
            references.append({"type": content["type"], "id": content["id"], "name": f"{key}:panel_{key}"})
        else:
            panel.update(type="lens", title=content["title"], embeddableConfig={"attributes": content})
            references += [{**r, "name": f"{key}:{r['name']}"} for r in content["references"]]
        panels.append(panel)
    return {"type": "dashboard", "id": "aq-forecast-dashboard", "references": references, "attributes": {
        "title": "Dự báo PM2.5", "description": "Dự báo 1 đến 24 giờ tới cho 20 điểm ở Việt Nam, cập nhật mỗi giờ, đặt cạnh thực tế",
        "controlGroupInput": group, "timeRestore": True, "timeFrom": "now-7d", "timeTo": "now+24h",
        "refreshInterval": {"pause": False, "value": 300000},
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": True, "syncCursor": True, "syncTooltips": False,
                                   "hidePanelTitles": False}),
        "panelsJSON": json.dumps(panels, ensure_ascii=False),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}}}


if __name__ == "__main__":
    objects = VIEWS + [FORECAST_MAP, ALERT_TABLE, dashboard()]
    for item in objects:
        item.update(coreMigrationVersion="8.8.0", typeMigrationVersion=FORMATS[item["type"]])
    target = Path(__file__).with_name("forecast.ndjson")
    target.write_text("".join(json.dumps(o, ensure_ascii=False, separators=(",", ":")) + "\n" for o in objects),
                      encoding="utf-8", newline="\n")
    print(f"wrote {target} ({len(PANELS)} panels)")
