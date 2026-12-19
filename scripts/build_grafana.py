"""Génère le dashboard Grafana (monitoring du speed layer)."""
import json
import pathlib

DS = {"type": "postgres", "uid": "taxi"}


def panel(i, title, kind, sql, x, y, w, h, unit="short", fmt="table", thresholds=None, desc="", opts=None, custom=None):
    d = {"unit": unit, "custom": custom or {}}
    if kind == "stat":
        thresholds = thresholds or [{"color": "blue", "value": None}]
    if thresholds:
        d["thresholds"] = {"mode": "absolute", "steps": thresholds}
        d["color"] = {"mode": "thresholds"}
    return {"id": i, "title": title, "type": kind, "datasource": DS, "description": desc,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "fieldConfig": {"defaults": d, "overrides": []}, "options": opts or {},
            "targets": [{"refId": "A", "datasource": DS, "rawQuery": True, "editorMode": "code", "format": fmt, "rawSql": sql}]}


G, O, R = ({"color": c, "value": v} for c, v in (("green", None), ("orange", 30), ("red", 60)))
TF = "WHERE $__timeFilter(processed_at)"
area = {"drawStyle": "line", "fillOpacity": 15, "lineWidth": 2, "showPoints": "never"}
panels = [
    panel(1, "Courses intégrées", "stat", f"SELECT sum(rows_inserted) AS courses FROM serving.rt_metrics {TF}", 0, 0, 6, 4),
    panel(2, "Latence p95 du dernier micro-batch", "stat", "SELECT latency_p95_s FROM serving.rt_metrics ORDER BY batch_id DESC LIMIT 1",
          6, 0, 6, 4, "s", thresholds=[G, O, R], desc="Du commit PostgreSQL à la disponibilité en Gold"),
    panel(3, "Taux de rejet", "stat", f"SELECT 100.0*sum(rows_rejected)/nullif(sum(rows_in),0) AS rejets FROM serving.rt_metrics {TF}",
          12, 0, 6, 4, "percent", thresholds=[G, {"color": "orange", "value": 10}, {"color": "red", "value": 20}]),
    panel(4, "Doublons écartés", "stat", f"SELECT sum(rows_duplicate) AS doublons FROM serving.rt_metrics {TF}", 18, 0, 6, 4),
    panel(5, "Événements par micro-batch", "timeseries",
          f'SELECT processed_at AS time, rows_inserted AS "conservés", rows_rejected AS "rejetés" FROM serving.rt_metrics {TF} ORDER BY 1',
          0, 4, 12, 8, fmt="time_series", custom=area),
    panel(6, "Latence de bout en bout", "timeseries",
          f'SELECT processed_at AS time, latency_p50_s AS "p50", latency_p95_s AS "p95" FROM serving.rt_metrics {TF} ORDER BY 1',
          12, 4, 12, 8, "s", "time_series", custom=area),
    panel(7, "Demande horaire reconstruite (heure des courses)", "barchart",
          "SELECT to_char(pickup_hour, 'DD/MM HH24h') AS heure, sum(trips)::bigint AS courses FROM serving.rt_demand "
          "WHERE pickup_hour > (SELECT max(pickup_hour) FROM serving.rt_demand) - interval '48 hours' GROUP BY pickup_hour ORDER BY pickup_hour",
          0, 12, 14, 9, opts={"xField": "heure", "xTickLabelSpacing": 100, "legend": {"showLegend": False}}),
    panel(8, "Zones les plus demandées (dernière heure complète)", "table",
          'SELECT z.zone_name AS "Zone", z.borough AS "Borough", d.trips AS "Courses", round(d.revenue) AS "Revenu ($)" '
          "FROM serving.rt_demand d LEFT JOIN serving.demand_zone z USING (zone_id) "
          "WHERE d.pickup_hour = (SELECT max(pickup_hour) - interval '1 hour' FROM serving.rt_demand) ORDER BY d.trips DESC LIMIT 10",
          14, 12, 10, 9),
]
dash = {"uid": "taxi-rt", "title": "Taxi - Monitoring temps réel", "timezone": "browser", "refresh": "5s", "schemaVersion": 40,
        "time": {"from": "now-30m", "to": "now"}, "panels": panels}
out = pathlib.Path(__file__).resolve().parent.parent / "docker/grafana/dashboards/realtime.json"
out.write_text(json.dumps(dash, indent=1, ensure_ascii=False), encoding="utf-8", newline="\n")
