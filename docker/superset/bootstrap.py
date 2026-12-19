"""Crée la connexion, les jeux de données, les graphiques et le dashboard métier via l'API Superset. Idempotent."""
import json
import os
import sys
import requests

URL = "http://localhost:8088/api/v1"
s = requests.Session()
tok = s.post(f"{URL}/security/login", json={"username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                                           "provider": "db", "refresh": True}).json()["access_token"]
s.headers["Authorization"] = f"Bearer {tok}"
s.headers["X-CSRFToken"] = s.get(f"{URL}/security/csrf_token/").json()["result"]
s.headers["Referer"] = URL


def upsert(kind, field, value, body, update=None):
    q = json.dumps({"filters": [{"col": field, "opr": "eq", "value": value}]})
    found = s.get(f"{URL}/{kind}/", params={"q": q}).json()["result"]
    if found:
        i = found[0]["id"]
        r = s.put(f"{URL}/{kind}/{i}", json=update if update is not None else body)
    else:
        r = s.post(f"{URL}/{kind}/", json=body)
    if not r.ok:
        sys.exit(f"{kind} {value}: {r.status_code} {r.text[:500]}")
    return found[0]["id"] if found else r.json()["id"]


uri = f"postgresql+psycopg2://bi_reader:{os.environ['BI_READER_PASSWORD']}@postgres/taxi"
db = upsert("database", "database_name", "Taxi serving", {"database_name": "Taxi serving", "sqlalchemy_uri": uri})


def dataset(name, sql):
    return upsert("dataset", "table_name", name, {"database": db, "schema": "serving", "table_name": name, "sql": sql}, {"sql": sql})


HIST = "month = '(tous)' AND day_type = '(tous)' AND "
D = {
    "kpi": dataset("ds_kpi", "SELECT trips, revenue, avg_ticket, avg_duration_min FROM serving.cube_trips WHERE grouping_level = 31"),
    "borough": dataset("ds_borough", f"SELECT borough, trips, revenue FROM serving.cube_trips WHERE {HIST} time_band = '(tous)' AND payment = '(tous)' AND borough <> '(tous)'"),
    "band": dataset("ds_band", "SELECT time_band, day_type, trips, avg_ticket FROM serving.cube_trips WHERE month = '(tous)' AND borough = '(tous)' AND payment = '(tous)' AND time_band <> '(tous)' AND day_type <> '(tous)'"),
    "pay": dataset("ds_pay", f"SELECT payment, trips, revenue FROM serving.cube_trips WHERE {HIST} time_band = '(tous)' AND borough = '(tous)' AND payment <> '(tous)'"),
    "day": dataset("ds_day", "SELECT date_trunc('day', pickup_hour) AS jour, source_layer, sum(trips) AS trips FROM serving.demand_borough_hour GROUP BY 1, 2"),
    "fc": dataset("ds_forecast", "SELECT pickup_hour, sum(actual) AS reel, sum(predicted) AS prevu FROM serving.forecast WHERE actual IS NOT NULL GROUP BY 1"),
    "tension": dataset("ds_tension", "SELECT borough, pickup_hour, round(predicted_trips::numeric) AS courses_prevues, available_drivers AS chauffeurs_disponibles, tension FROM serving.tension"),
    "next": dataset("ds_next", "SELECT zone_name, borough, predicted FROM serving.forecast WHERE pickup_hour = (SELECT max(pickup_hour) FROM serving.forecast)"),
}


def m(col, label, agg="SUM"):
    return {"expressionType": "SQL", "sqlExpression": f"{agg}({col})", "label": label}


def chart(name, ds, viz, **p):
    params = {"viz_type": viz, "datasource": f"{D[ds]}__table", "time_range": "No filter", "adhoc_filters": [], "row_limit": 1000, **p}
    return upsert("chart", "slice_name", name, {"slice_name": name, "viz_type": viz, "datasource_id": D[ds],
                                                "datasource_type": "table", "params": json.dumps(params)})


ts = dict(show_legend=True, rich_tooltip=True, y_axis_format="SMART_NUMBER", color_scheme="supersetColors")
R = [
    [(chart("Courses (T1 2025)", "kpi", "big_number_total", metric=m("trips", "Courses"), y_axis_format=",d"), 3, 22),
     (chart("Chiffre d'affaires ($)", "kpi", "big_number_total", metric=m("revenue", "CA"), y_axis_format="$,.3s"), 3, 22),
     (chart("Ticket moyen ($)", "kpi", "big_number_total", metric=m("avg_ticket", "Ticket", "AVG"), y_axis_format="$,.2f"), 3, 22),
     (chart("Durée moyenne (min)", "kpi", "big_number_total", metric=m("avg_duration_min", "Durée", "AVG"), y_axis_format=",.1f"), 3, 22)],
    [(chart("Demande quotidienne : batch puis temps réel", "day", "echarts_timeseries_line", x_axis="jour", time_grain_sqla="P1D",
            metrics=[m("trips", "Courses")], groupby=["source_layer"], **ts), 12, 48)],
    [(chart("Demande réelle et prévue (avril)", "fc", "echarts_timeseries_line", x_axis="pickup_hour", time_grain_sqla="PT1H",
            metrics=[m("reel", "Réel"), m("prevu", "Prévu")], groupby=[], **ts), 8, 50),
     (chart("Tension offre/demande, heure suivante", "tension", "table", query_mode="raw",
            all_columns=["borough", "courses_prevues", "chauffeurs_disponibles", "tension"], order_by_cols=['["tension", false]']), 4, 50)],
    [(chart("Courses par tranche horaire", "band", "echarts_timeseries_bar", x_axis="time_band", metrics=[m("trips", "Courses")],
            groupby=["day_type"], stack="Stack", x_axis_sort_asc=True, **ts), 5, 50),
     (chart("Revenu par mode de paiement", "pay", "pie", metric=m("revenue", "CA"), groupby=["payment"], donut=True,
            show_labels=True, label_type="key_percent", color_scheme="supersetColors"), 3, 50),
     (chart("Zones à couvrir en priorité (heure suivante)", "next", "table", query_mode="raw",
            all_columns=["zone_name", "borough", "predicted"], order_by_cols=['["predicted", false]'], row_limit=10), 4, 50)],
]
pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
       "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
       "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "Pilotage de la flotte de taxis"}}}
ids = []
for r, row in enumerate(R):
    rid = f"ROW-{r}"
    pos["GRID_ID"]["children"].append(rid)
    pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for cid, w, h in row:
        k = f"CHART-{cid}"
        ids.append(cid)
        pos[rid]["children"].append(k)
        pos[k] = {"type": "CHART", "id": k, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid], "meta": {"chartId": cid, "width": w, "height": h}}
dash = upsert("dashboard", "slug", "taxi", {"dashboard_title": "Pilotage de la flotte de taxis", "slug": "taxi", "published": True,
                                           "position_json": json.dumps(pos)})
for cid in ids:
    s.put(f"{URL}/chart/{cid}", json={"dashboards": [dash]}).raise_for_status()
print("Dashboard prêt : /superset/dashboard/taxi/")
