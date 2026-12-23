"""Tạo dashboard.ndjson: dashboard "Chất lượng không khí" cho Kibana 8.17.

Sửa biểu đồ ở đây, chạy `python kibana/build_dashboard.py`, rồi nhập lại vào Kibana:
`docker compose run --rm -e KIBANA_OVERWRITE=1 kibana-init`.
Hợp đồng hiển thị: docs/SCHEMA_CONTRACT.md mục 6 (hai lớp Batch + Realtime, heatmap Giờ x Thứ, bản đồ trạm, cảnh báo).
"""
import json
from pathlib import Path

VERSION = "8.17.4"
# Saved object formats of Kibana 8.17. Without them the import runs every migration since Kibana 6 and fails.
FORMATS = {"dashboard": "10.2.0", "search": "10.5.0", "index-pattern": "8.0.0", "map": "8.4.0"}
REALTIME, BATCH, ALERTS = "aq-realtime", "aq-batch", "aq-alerts"

# US EPA colours. Vàng đậm hơn bản gốc để đọc được trên nền trắng.
LEVELS = [("GOOD", "Tốt", "#00A65A", 0), ("MODERATE", "Trung bình", "#E6C200", 51), ("USG", "Kém", "#FF7E00", 101),
          ("UNHEALTHY", "Xấu", "#E60000", 151), ("VERY_UNHEALTHY", "Rất xấu", "#8F3F97", 201),
          ("HAZARDOUS", "Nguy hại", "#7E0023", 301)]
HISTORY, NOW = "#6092C0", "#D6432F"


# --- Data views -------------------------------------------------------------------------------------------------
def local(field, pattern):
    return ("if (doc['%s'].size() > 0) { emit(doc['%s'].value.withZoneSameInstant(ZoneId.of('Asia/Ho_Chi_Minh'))"
            ".format(DateTimeFormatter.ofPattern('%s'))) }" % (field, field, pattern))


def weekday(field):
    return ("if (doc['%s'].size() > 0) { int d = doc['%s'].value.withZoneSameInstant(ZoneId.of('Asia/Ho_Chi_Minh'))"
            ".getDayOfWeekEnum().getValue(); emit(d == 7 ? 'Chủ nhật' : 'Thứ ' + (d + 1)) }"
            % (field, field))


def data_view(identifier, index, name, time_field=None, **runtime):
    attributes = {"title": index, "name": name, "allowNoIndex": True, "runtimeFieldMap": json.dumps(
        {field: {"type": kind, "script": {"source": script}} for field, (kind, script) in runtime.items()})}
    if time_field:
        attributes["timeFieldName"] = time_field
    return {"type": "index-pattern", "id": identifier, "references": [], "attributes": attributes}


LEVEL_SCRIPT = "if (doc['aqi'].size() > 0) { long a = doc['aqi'].value; emit(%s'%s') }" % (
    "".join(f"a >= {low} ? '{key}' : " for key, _, _, low in reversed(LEVELS[1:])), LEVELS[0][0])
VIEWS = [
    data_view(REALTIME, "aqi_rt_5m", "AQ realtime (5 phút)", "window_start",
              local_hour=("keyword", local("window_start", "HH"))),
    # No time field: these charts always show the whole history, whatever period is chosen for the live data.
    data_view(BATCH, "aqi_batch_hourly", "AQ lịch sử (theo giờ)",
              local_hour=("keyword", local("hour_ts", "HH")), local_weekday=("keyword", weekday("hour_ts")),
              aqi_level=("keyword", LEVEL_SCRIPT), is_simulated=("boolean", "emit(false)")),
    data_view(ALERTS, "alerts", "AQ cảnh báo", "detected_at"),
]


# --- Lens columns -----------------------------------------------------------------------------------------------
def number(label, operation, field, decimals=0, where=None):
    column = {"label": label, "customLabel": True, "dataType": "number", "operationType": operation, "scale": "ratio",
              "sourceField": field, "isBucketed": False,
              "params": {"format": {"id": "number", "params": {"decimals": decimals}}}}
    if where:
        column["filter"] = {"query": where, "language": "kuery"}
    return column


def rows(label):
    return number(label, "count", "___records___")


def top(label, field, size, order=None):
    """Values of a field: alphabetical, or the largest by column `order`."""
    return {"label": label, "customLabel": True, "dataType": "string", "operationType": "terms", "scale": "ordinal",
            "sourceField": field, "isBucketed": True,
            "params": {"size": size, "orderBy": {"type": "column", "columnId": order} if order else
                       {"type": "alphabetical", "fallback": False}, "orderDirection": "desc" if order else "asc",
                       "otherBucket": False, "missingBucket": False, "parentFormat": {"id": "terms"}}}


def over_time(field, interval="auto"):
    return {"label": "Thời gian", "customLabel": True, "dataType": "date", "operationType": "date_histogram",
            "sourceField": field, "isBucketed": True, "scale": "interval",
            # A fixed interval is used for history, which must not follow the time picker.
            "params": {"interval": interval, "includeEmptyRows": False, "dropPartials": False,
                       "ignoreTimeRange": interval != "auto"}}


# --- Panels -----------------------------------------------------------------------------------------------------
def lens(title, kind, layers, visualization):
    """layers: {layer id: (data view, columns)}"""
    return {"title": title, "visualizationType": kind, "type": "lens",
            "references": [{"type": "index-pattern", "id": view, "name": f"indexpattern-datasource-layer-{layer}"}
                           for layer, (view, _) in layers.items()],
            "state": {"visualization": visualization, "query": {"query": "", "language": "kuery"}, "filters": [],
                      "datasourceStates": {"formBased": {"layers": {
                          layer: {"columnOrder": list(columns), "columns": columns, "incompleteColumns": {}}
                          for layer, (_, columns) in layers.items()}}},
                      "internalReferences": [], "adHocDataViews": {}}}


def big_number(title, view, column, subtitle):
    return lens(title, "lnsMetric", {"a": (view, {"value": column})},
                {"layerId": "a", "layerType": "data", "metricAccessor": "value", "subtitle": subtitle})


def xy(title, layers, y_title, legend=True):
    """layers: [(data view, columns, series type, colour or None)] with columns x, y and optionally split."""
    # Column ids must differ between layers, or Kibana shows the last label for all of them.
    layers = [(view, {f"{name}{i}": {**column, "params": {**column["params"], "orderBy": {
        "type": "column", "columnId": f"y{i}"}}} if column.get("params", {}).get("orderBy", {}).get("columnId") else column
        for name, column in columns.items()}, kind, colour) for i, (view, columns, kind, colour) in enumerate(layers)]
    return lens(title, "lnsXY", {f"l{i}": layer[:2] for i, layer in enumerate(layers)}, {
        "legend": {"isVisible": legend, "position": "bottom", "legendSize": "auto"}, "valueLabels": "hide",
        "preferredSeriesType": layers[0][2], "fittingFunction": "Linear", "yTitle": y_title,
        "axisTitlesVisibilitySettings": {"x": False, "yLeft": True, "yRight": False},
        "layers": [{"layerId": f"l{i}", "layerType": "data", "seriesType": kind, "xAccessor": f"x{i}", "accessors": [f"y{i}"],
                    **({"splitAccessor": f"split{i}"} if f"split{i}" in columns else {}),
                    **({"yConfig": [{"forAccessor": f"y{i}", "color": colour}]} if colour else {})}
                   for i, (_, columns, kind, colour) in enumerate(layers)]})


def heatmap(title, view, x, y, value):
    stops = [(0, "#FFF7EC"), (9.1, "#FDD49E"), (20, "#FDBB84"), (35.5, "#FC8D59"), (55.5, "#D7301F"), (125.5, "#7F0000")]
    return lens(title, "lnsHeatmap", {"a": (view, {"x": x, "y": y, "value": value})}, {
        "layerId": "a", "layerType": "data", "shape": "heatmap", "xAccessor": "x", "yAccessor": "y",
        "valueAccessor": "value", "legend": {"isVisible": True, "position": "right", "type": "heatmap_legend"},
        "gridConfig": {"type": "heatmap_grid", "isCellLabelVisible": False, "isYAxisLabelVisible": True,
                       "isXAxisLabelVisible": True, "isYAxisTitleVisible": False, "isXAxisTitleVisible": False},
        "palette": {"type": "palette", "name": "custom", "accessor": "value", "params": {
            "name": "custom", "reverse": False, "rangeType": "number", "rangeMin": 0, "rangeMax": None,
            "continuity": "above", "progression": "fixed", "steps": len(stops), "maxSteps": 6,
            "colorStops": [{"color": c, "stop": s} for s, c in stops],
            "stops": [{"color": c, "stop": stops[i + 1][0] if i + 1 < len(stops) else 1000}
                      for i, (_, c) in enumerate(stops)]}}})


def station_layer(identifier, label, view, time_field, border, extra):
    """Newest document of each station, coloured by AQI level."""
    fixed = lambda value: {"type": "STATIC", "options": value}  # noqa: E731
    return {"id": identifier, "label": label, "type": "GEOJSON_VECTOR", "visible": True, "minZoom": 0, "maxZoom": 24,
            "alpha": 0.9, "includeInFitToBounds": True, "joins": [],
            "sourceDescriptor": {
                "id": identifier + "-source", "type": "ES_SEARCH", "indexPatternRefName": f"layer_{identifier}_ref",
                "geoField": "location", "scalingType": "TOP_HITS", "topHitsGroupByTimeseries": False,
                "topHitsSplitField": "station_id", "topHitsSize": 1, "sortField": time_field, "sortOrder": "desc",
                "filterByMapBounds": False, "applyGlobalQuery": True, "applyGlobalTime": True, "applyForceRefresh": True,
                "tooltipProperties": ["city", "station_id", "pm25", "aqi", "aqi_level", time_field] + extra},
            "style": {"type": "VECTOR", "isTimeAware": True, "properties": {
                "fillColor": {"type": "DYNAMIC", "options": {
                    "type": "CATEGORICAL", "field": {"name": "aqi_level", "origin": "source"},
                    "useCustomColorPalette": True, "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                    "customColorPalette": [{"stop": None, "color": "#98A2B3"}] +
                                          [{"stop": key, "color": colour} for key, _, colour, _ in LEVELS]}},
                "lineColor": fixed({"color": border}), "lineWidth": fixed({"size": 1}),
                "iconSize": fixed({"size": 9}), "symbolizeAs": {"options": {"value": "circle"}},
                "icon": fixed({"value": "marker"}), "iconOrientation": fixed({"orientation": 0}),
                "labelText": fixed({"value": ""}), "labelColor": fixed({"color": "#000000"}),
                "labelSize": fixed({"size": 14}), "labelBorderColor": fixed({"color": "#FFFFFF"}),
                "labelBorderSize": {"options": {"size": "SMALL"}}}}}


STATION_MAP = {
    "type": "map", "id": "aq-station-map",
    "references": [{"type": "index-pattern", "id": BATCH, "name": "layer_history_ref"},
                   {"type": "index-pattern", "id": REALTIME, "name": "layer_realtime_ref"}],
    "attributes": {
        "title": "Bản đồ trạm theo mức AQI", "description": "", "uiStateJSON": json.dumps(
            {"isLayerTOCOpen": False, "openTOCDetails": []}),
        "layerListJSON": json.dumps([
            {"id": "base", "label": "Nền", "type": "EMS_VECTOR_TILE", "visible": True, "minZoom": 0, "maxZoom": 24,
             "alpha": 1, "sourceDescriptor": {"type": "EMS_TMS", "isAutoSelect": True, "lightModeDefault": "road_map_desaturated"},
             "style": {"type": "EMS_VECTOR_TILE", "color": ""}, "includeInFitToBounds": True},
            # Below the live layer: ASEAN stations have only this one.
            station_layer("history", "Lịch sử: giờ mới nhất", BATCH, "hour_ts", "#98A2B3", []),
            station_layer("realtime", "Realtime: cửa sổ mới nhất", REALTIME, "window_start", "#000000",
                          ["z_score", "is_simulated"]),
        ], ensure_ascii=False),
        "mapStateJSON": json.dumps({
            "zoom": 3.3, "center": {"lon": 109, "lat": 8}, "timeFilters": {"from": "now-24h", "to": "now"},
            "refreshConfig": {"isPaused": False, "interval": 60000}, "query": {"query": "", "language": "kuery"},
            "filters": [], "settings": {"autoFitToDataBounds": False, "initialLocation": "LAST_SAVED_LOCATION"}})}}

ALERT_TABLE = {
    "type": "search", "id": "aq-alert-list",
    "references": [{"type": "index-pattern", "id": ALERTS, "name": "kibanaSavedObjectMeta.searchSourceJSON.index"}],
    "attributes": {"title": "Cảnh báo mới nhất", "columns": ["city", "alert_type", "severity", "observed_value",
                                                             "z_score", "aqi", "is_simulated", "message"],
                   "sort": [["detected_at", "desc"]], "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                       {"query": {"query": "", "language": "kuery"}, "filter": [],
                        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}}}

PM25 = "PM2.5 (µg/m³)"
PANELS = [  # (width of 48, height, panel)
    (12, 6, big_number("Trạm có dữ liệu", REALTIME, number("trạm", "unique_count", "station_id"), "Trong khoảng đã chọn")),
    (12, 6, big_number("PM2.5 trung bình", REALTIME, number("µg/m³", "average", "pm25", 1), "Trong khoảng đã chọn")),
    (12, 6, big_number("AQI cao nhất", REALTIME, number("AQI", "max", "aqi"), "Từ 151 là mức Xấu")),
    (12, 6, big_number("Cảnh báo", ALERTS, rows("cảnh báo"), "Trong khoảng đã chọn")),
    (24, 18, STATION_MAP),
    (24, 18, xy("PM2.5 realtime theo thành phố (8 nơi cao nhất)", [
        (REALTIME, {"x": over_time("window_start"), "split": top("Thành phố", "city", 8, "y"),
                    "y": number(PM25, "average", "pm25", 1)}, "line", None)], PM25)),
    (24, 13, xy("PM2.5 theo giờ trong ngày: lịch sử và hiện tại (giờ Việt Nam)", [
        (BATCH, {"x": top("Giờ", "local_hour", 24), "y": number("Trung bình lịch sử", "average", "pm25", 1)},
         "area", HISTORY),
        (REALTIME, {"x": top("Giờ", "local_hour", 24), "y": number("Khoảng đã chọn", "average", "pm25", 1)},
         "line", NOW)], PM25)),
    (24, 13, heatmap("PM2.5 lịch sử theo Giờ x Thứ (giờ Việt Nam)", BATCH, top("Giờ", "local_hour", 24),
                     top("Thứ", "local_weekday", 7), number(PM25, "average", "pm25", 1))),
    (24, 13, xy("PM2.5 lịch sử theo quốc gia (trung bình ngày)", [
        (BATCH, {"x": over_time("hour_ts", "1d"), "split": top("Quốc gia", "country", 7),
                 "y": number(PM25, "average", "pm25", 1)}, "line", None)], PM25)),
    (24, 13, xy("Số cảnh báo theo loại", [
        (ALERTS, {"x": over_time("detected_at"), "split": top("Loại", "alert_type", 3), "y": rows("Cảnh báo")},
         "bar_stacked", None)], "Cảnh báo")),
    (48, 14, ALERT_TABLE),
]


def controls():
    fields = [("Quốc gia", "country"), ("Thành phố", "city"), ("Dữ liệu giả lập", "is_simulated")]
    panels = {f"c{i}": {"type": "optionsListControl", "order": i, "grow": True, "width": "medium", "explicitInput": {
        "id": f"c{i}", "fieldName": field, "title": title, "searchTechnique": "prefix",
        # Only real data at first, so that simulated spikes do not show up in the headline numbers.
        "selectedOptions": ["false"] if field == "is_simulated" else [],
        "enhancements": {}}} for i, (title, field) in enumerate(fields)}
    # is_simulated is missing from the history index, so its choices come from the live data.
    views = [BATCH, BATCH, REALTIME]
    references = [{"type": "index-pattern", "id": view, "name": f"controlGroup_c{i}:optionsListDataView"}
                  for i, view in enumerate(views)]
    return {"controlStyle": "oneLine", "chainingSystem": "NONE", "showApplySelections": False,
            "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False,
                                                    "ignoreTimerange": False, "ignoreValidations": False}),
            "panelsJSON": json.dumps(panels, ensure_ascii=False)}, references


def dashboard():
    group, references = controls()
    panels, x, y, row = [], 0, 0, 0
    for i, (width, height, content) in enumerate(PANELS, 1):
        if x + width > 48:
            x, y, row = 0, y + row, 0
        key = f"aq{i}"  # not "p1": Kibana mixes up dashboards whose panels share ids when you switch between them
        panel = {"version": VERSION, "panelIndex": key, "gridData": {"x": x, "y": y, "w": width, "h": height, "i": key}}
        x, row = x + width, max(row, height)
        if "id" in content:  # saved on its own
            panel.update(type=content["type"], panelRefName=f"panel_{key}", embeddableConfig={"enhancements": {}})
            references.append({"type": content["type"], "id": content["id"], "name": f"{key}:panel_{key}"})
        else:
            panel.update(type="lens", title=content["title"], embeddableConfig={"attributes": content})
            references += [{**r, "name": f"{key}:{r['name']}"} for r in content["references"]]
        panels.append(panel)
    return {"type": "dashboard", "id": "aq-dashboard", "references": references, "attributes": {
        "title": "Chất lượng không khí", "description": "Realtime 5 phút, lịch sử theo giờ và cảnh báo",
        "controlGroupInput": group, "timeRestore": True, "timeFrom": "now-24h", "timeTo": "now",
        "refreshInterval": {"pause": False, "value": 60000},
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": True, "syncCursor": True, "syncTooltips": False,
                                   "hidePanelTitles": False}),
        "panelsJSON": json.dumps(panels, ensure_ascii=False),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": []})}}}


if __name__ == "__main__":
    objects = VIEWS + [STATION_MAP, ALERT_TABLE, dashboard()]
    for item in objects:
        item.update(coreMigrationVersion="8.8.0", typeMigrationVersion=FORMATS[item["type"]])
    target = Path(__file__).with_name("dashboard.ndjson")
    target.write_text("".join(json.dumps(o, ensure_ascii=False, separators=(",", ":")) + "\n" for o in objects),
                      encoding="utf-8", newline="\n")
    print(f"wrote {target} ({len(PANELS)} panels)")
