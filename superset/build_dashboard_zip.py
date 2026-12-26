"""Build an importable Apache Superset 1.5.3 dashboard export zip from dashboard_spec.json."""

import argparse
import datetime
import json
import os
import re
import sys
import uuid
import zipfile

import yaml

NS = uuid.UUID("7a4f4a1e-8c4f-4f9e-b14a-0c8e5c0a1000")


def _deterministic_uuid(key):
    return str(uuid.uuid5(NS, key))


def _slug(text):
    return re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_")


def _dump_yaml(data):
    try:
        return yaml.safe_dump(data, sort_keys=False, default_flow_style=False, allow_unicode=True)
    except TypeError:
        return yaml.safe_dump(data, default_flow_style=False, allow_unicode=True)


def _to_adhoc_metric(metric_spec, saved_metric_names):
    """Convert a metric spec (dict or string) into a Superset 1.5.3 metric object."""
    if isinstance(metric_spec, dict):
        if "expressionType" in metric_spec:
            return metric_spec
        sql_expr = metric_spec["sql"]
        label = metric_spec.get("label") or sql_expr
        return {
            "expressionType": "SQL",
            "sqlExpression": sql_expr,
            "column": None,
            "aggregate": None,
            "datasourceWarning": False,
            "hasCustomLabel": bool(metric_spec.get("label")),
            "label": label,
            "optionName": "metric_" + _slug(label).lower()[:32],
        }
    if isinstance(metric_spec, str):
        if metric_spec in saved_metric_names:
            return metric_spec
        return {
            "expressionType": "SQL",
            "sqlExpression": metric_spec,
            "column": None,
            "aggregate": None,
            "datasourceWarning": False,
            "hasCustomLabel": False,
            "label": metric_spec,
            "optionName": "metric_" + _slug(metric_spec).lower()[:32],
        }
    return metric_spec


def _build_chart_params(chart, ds_def):
    """Build Superset 1.5.3-compatible form_data/params from chart spec."""
    viz_type = chart["viz_type"]
    saved_metrics = {"count"}
    for m in ds_def.get("metrics", []):
        if isinstance(m, dict) and m.get("metric_name"):
            saved_metrics.add(m["metric_name"])

    params = {
        "viz_type": viz_type,
        "time_range": chart.get("time_range", "No filter"),
        "row_limit": int(chart.get("row_limit", 1000)),
        "adhoc_filters": chart.get("adhoc_filters", []),
        "color_scheme": chart.get("color_scheme", "supersetColors"),
    }

    granularity = chart.get("granularity_sqla")
    if granularity is None and ds_def.get("main_dttm_col"):
        granularity = ds_def["main_dttm_col"]
    if granularity:
        params["granularity_sqla"] = granularity
    if chart.get("time_grain_sqla"):
        params["time_grain_sqla"] = chart["time_grain_sqla"]

    if chart.get("x_axis") is not None:
        params["x_axis"] = chart["x_axis"]
    if chart.get("x_axis_title"):
        params["x_axis_title"] = chart["x_axis_title"]
        params["x_axis_label"] = chart["x_axis_title"]

    if viz_type == "pie":
        params["groupby"] = chart.get("groupby", [])
        raw_metric = chart.get("metric")
        if raw_metric is None and chart.get("metrics"):
            raw_metric = chart["metrics"][0]
        params["metric"] = _to_adhoc_metric(raw_metric or "count", saved_metrics)
        params["show_labels"] = chart.get("show_labels", True)
        params["show_legend"] = chart.get("show_legend", True)
        params["label_type"] = chart.get("label_type", "key_value_percent")
        params["sort_by_metric"] = chart.get("sort_by_metric", True)
    elif viz_type == "table":
        query_mode = chart.get("query_mode", "aggregate")
        params["query_mode"] = query_mode
        if query_mode == "raw":
            params["all_columns"] = chart.get("all_columns", [])
            params["groupby"] = []
            params["metrics"] = []
        else:
            params["groupby"] = chart.get("groupby", [])
            params["metrics"] = [
                _to_adhoc_metric(m, saved_metrics) for m in chart.get("metrics", [])
            ]
        if chart.get("order_by_cols"):
            params["order_by_cols"] = [
                json.dumps(item) if isinstance(item, list) else item
                for item in chart["order_by_cols"]
            ]
        if chart.get("timeseries_limit_metric") is not None:
            params["timeseries_limit_metric"] = _to_adhoc_metric(
                chart["timeseries_limit_metric"], saved_metrics
            )
        elif chart.get("orderby") is not None:
            params["timeseries_limit_metric"] = _to_adhoc_metric(
                chart["orderby"], saved_metrics
            )
        if "order_desc" in chart:
            params["order_desc"] = bool(chart["order_desc"])
        params["include_search"] = bool(chart.get("include_search", True))
        params["page_length"] = int(chart.get("page_length", 25))
        params["show_cell_bars"] = bool(chart.get("show_cell_bars", False))
    elif viz_type == "mixed_timeseries":
        params["groupby"] = chart.get("groupby", [])
        params["metrics"] = [
            _to_adhoc_metric(m, saved_metrics) for m in chart.get("metrics", [])
        ]
        params["groupby_b"] = chart.get("groupby_b", [])
        params["metrics_b"] = [
            _to_adhoc_metric(m, saved_metrics) for m in chart.get("metrics_b", [])
        ]
        params["seriesType"] = chart.get("seriesType", "bar")
        params["seriesTypeB"] = chart.get("seriesTypeB", "line")
        params["yAxisIndex"] = int(chart.get("yAxisIndex", 0))
        params["yAxisIndexB"] = int(chart.get("yAxisIndexB", 1))
        params["order_desc"] = bool(chart.get("order_desc", True))
        params["order_desc_b"] = bool(chart.get("order_desc_b", True))
        params["row_limit_b"] = int(chart.get("row_limit_b", chart.get("row_limit", 1000)))
        params["adhoc_filters_b"] = chart.get("adhoc_filters_b", [])
        params["show_legend"] = chart.get("show_legend", True)
        if chart.get("dual_axis"):
            params["y_axis_bounds"] = chart.get("y_axis_bounds", [None, None])
            params["y_axis_bounds_secondary"] = chart.get("y_axis_bounds_secondary", [None, None])
            if chart.get("y_axis_title"):
                params["y_axis_title"] = chart["y_axis_title"]
            if chart.get("y_axis_title_secondary"):
                params["y_axis_title_secondary"] = chart["y_axis_title_secondary"]
    else:
        params["groupby"] = chart.get("groupby", [])
        params["metrics"] = [
            _to_adhoc_metric(m, saved_metrics) for m in chart.get("metrics", ["count"])
        ]
        if chart.get("orientation"):
            params["orientation"] = chart["orientation"]
        if "order_desc" in chart:
            params["order_desc"] = bool(chart["order_desc"])
        if "stack" in chart:
            params["stack"] = bool(chart["stack"])
        if chart.get("orderby"):
            params["orderby"] = _to_adhoc_metric(chart["orderby"], saved_metrics)
        if chart.get("seriesType"):
            params["seriesType"] = chart["seriesType"]
        if chart.get("y_axis_bounds"):
            params["y_axis_bounds"] = chart["y_axis_bounds"]
        if chart.get("y_axis_title"):
            params["y_axis_title"] = chart["y_axis_title"]
        params["show_legend"] = chart.get("show_legend", True)
        params["rich_tooltip"] = True

    if chart.get("description"):
        params["description"] = chart["description"]

    if chart.get("params"):
        params.update(chart["params"])

    return params


def build_zip(spec_path, output_zip):
    with open(spec_path, "r", encoding="utf-8") as handle:
        spec = json.load(handle)

    root_dir = "dashboard_export"
    db_uuid = _deterministic_uuid("db:" + spec["database_name"])
    dash_uuid = _deterministic_uuid("dash:" + spec["dashboard_title"])

    dataset_uuids = {}
    dataset_defs = {}
    files = {}

    files[root_dir + "/metadata.yaml"] = _dump_yaml(
        {
            "version": "1.0.0",
            "type": "Dashboard",
            "timestamp": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S+00:00"),
        }
    )

    files[root_dir + "/databases/" + _slug(spec["database_name"]) + ".yaml"] = _dump_yaml(
        {
            "database_name": spec["database_name"],
            "sqlalchemy_uri": spec["sqlalchemy_uri"],
            "cache_timeout": None,
            "expose_in_sqllab": True,
            "allow_run_async": False,
            "allow_ctas": False,
            "allow_cvas": False,
            "allow_file_upload": False,
            "extra": {"allows_virtual_table_explore": True},
            "uuid": db_uuid,
            "version": "1.0.0",
        }
    )

    for ds in spec["datasets"]:
        table_name = ds["table_name"]
        ds_uuid = _deterministic_uuid("dataset:" + table_name)
        dataset_uuids[table_name] = ds_uuid
        dataset_defs[table_name] = ds
        cols = []
        for col_def in ds["columns"]:
            cols.append(
                {
                    "column_name": col_def["name"],
                    "verbose_name": col_def.get("verbose_name"),
                    "is_dttm": bool(col_def.get("is_dttm", False)),
                    "is_active": True,
                    "type": col_def["type"],
                    "groupby": True,
                    "filterable": True,
                    "expression": None,
                    "description": col_def.get("description"),
                    "python_date_format": None,
                    "extra": None,
                }
            )
        ds_metrics = [
            {
                "metric_name": "count",
                "verbose_name": "COUNT(*)",
                "metric_type": "count",
                "expression": "COUNT(*)",
            }
        ]
        for custom_m in ds.get("metrics", []):
            ds_metrics.append(custom_m)

        files[
            root_dir + "/datasets/" + _slug(spec["database_name"]) + "/" + table_name + ".yaml"
        ] = _dump_yaml(
            {
                "table_name": table_name,
                "main_dttm_col": ds.get("main_dttm_col"),
                "description": ds.get("description"),
                "default_endpoint": None,
                "offset": 0,
                "cache_timeout": None,
                "schema": spec["schema"],
                "sql": ds.get("sql"),
                "params": None,
                "template_params": None,
                "filter_select_enabled": True,
                "fetch_values_predicate": None,
                "extra": None,
                "uuid": ds_uuid,
                "metrics": ds_metrics,
                "columns": cols,
                "version": "1.0.0",
                "database_uuid": db_uuid,
            }
        )

    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "HEADER_ID": {
            "id": "HEADER_ID",
            "meta": {"text": spec["dashboard_title"]},
            "type": "HEADER",
        },
        "GRID_ID": {"children": [], "id": "GRID_ID", "parents": ["ROOT_ID"], "type": "GRID"},
    }

    row_buckets = []
    current_row = []
    for chart in spec["charts"]:
        chart_id = int(chart["id"])
        chart_uuid = _deterministic_uuid("chart:%d:%s" % (chart_id, chart["slice_name"]))
        ds_name = chart["dataset"]
        params = _build_chart_params(chart, dataset_defs[ds_name])
        description = chart.get(
            "description",
            "Lambda %s view on %s" % (chart.get("layer", "analytics"), ds_name),
        )
        files[
            root_dir + "/charts/" + _slug(chart["slice_name"]) + "_%d.yaml" % chart_id
        ] = _dump_yaml(
            {
                "slice_name": chart["slice_name"],
                "viz_type": chart["viz_type"],
                "params": params,
                "query_context": None,
                "cache_timeout": None,
                "uuid": chart_uuid,
                "version": "1.0.0",
                "dataset_uuid": dataset_uuids[ds_name],
            }
        )
        current_row.append((chart_id, chart_uuid, chart["slice_name"]))
        if len(current_row) == 2:
            row_buckets.append(current_row)
            current_row = []
    if current_row:
        row_buckets.append(current_row)

    for r_idx, row_charts in enumerate(row_buckets):
        row_id = "ROW-LAMBDA-%d" % r_idx
        row_children = []
        width = 12 // len(row_charts)
        for cid, cuuid, cname in row_charts:
            comp_id = "CHART-%d" % cid
            row_children.append(comp_id)
            position[comp_id] = {
                "children": [],
                "id": comp_id,
                "meta": {
                    "chartId": cid,
                    "height": 50,
                    "sliceName": cname,
                    "uuid": cuuid,
                    "width": width,
                },
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "type": "CHART",
            }
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "children": row_children,
            "id": row_id,
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
            "parents": ["ROOT_ID", "GRID_ID"],
            "type": "ROW",
        }

    files[root_dir + "/dashboards/" + _slug(spec["dashboard_title"]) + ".yaml"] = _dump_yaml(
        {
            "dashboard_title": spec["dashboard_title"],
            "description": "End-to-end Lambda Architecture (Speed + Batch + ML Reliability) Traffic Accidents Dashboard",
            "css": "",
            "slug": "traffic-accidents-lambda",
            "uuid": dash_uuid,
            "position": position,
            "metadata": {
                "refresh_frequency": 30,
                "cross_filters_enabled": True,
                "default_filters": "{}",
            },
            "version": "1.0.0",
        }
    )

    os.makedirs(os.path.dirname(os.path.abspath(output_zip)), exist_ok=True)
    with zipfile.ZipFile(output_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for arcname, content in files.items():
            zf.writestr(arcname, content.encode("utf-8"))
    return output_zip


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(description="Build Superset dashboard export zip")
    parser.add_argument("--spec", default=os.path.join(here, "dashboard_spec.json"))
    parser.add_argument("--output", default=os.path.join(here, "dashboard_export.zip"))
    args = parser.parse_args()
    out = build_zip(args.spec, args.output)
    print("[build_dashboard_zip] Generated " + out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
