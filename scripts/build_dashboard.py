"""
Write the dashboard definition, src/dashboard/ferries.lvdash.json.

The dashboard is kept as code here and the JSON is generated, so a change to
a chart is a readable diff. Run from the repository root, then deploy:

    python scripts/build_dashboard.py
    databricks bundle deploy -t dev

Queries name gold tables without catalog or schema: the bundle sets them
(resources/dashboard.yml).
"""

import json


def lines(sql):
    sql = sql.strip("\n")
    parts = sql.split("\n")
    return [p + "\n" for p in parts[:-1]] + [parts[-1]]


DATASETS = [
    (
        "headline",
        "Headline figures",
        """
SELECT
  (SELECT sum(trips) FROM gold_route_daily) AS sailings,
  (SELECT round(sum(trips) / count(DISTINCT service_date)) FROM gold_route_daily) AS sailings_per_day,
  (SELECT count(DISTINCT mmsi) FROM gold_vessel_daily WHERE trips > 0) AS ferries,
  (SELECT round(sum(distance_km)) FROM gold_vessel_daily) AS distance_km
""",
    ),
    (
        "route_days",
        "Sailings per route and day",
        """
SELECT service_date, route, trips, vessels, avg_duration_minutes, p90_duration_minutes,
       p90_duration_minutes - avg_duration_minutes AS p90_extra_minutes
FROM gold_route_daily
""",
    ),
    (
        "routes",
        "Route summary",
        """
SELECT
  route,
  round(avg(trips), 1) AS sailings_per_day,
  round(avg(CASE WHEN month(service_date) IN (6, 7, 8) THEN trips END), 1) AS summer_sailings_per_day,
  round(avg(CASE WHEN month(service_date) IN (12, 1, 2) THEN trips END), 1) AS winter_sailings_per_day,
  round(avg(vessels), 1) AS boats_per_day,
  round(sum(avg_duration_minutes * trips) / sum(trips), 1) AS avg_crossing_minutes,
  round(avg(p90_duration_minutes), 1) AS p90_crossing_minutes
FROM gold_route_daily
GROUP BY route
ORDER BY sailings_per_day DESC
""",
    ),
    (
        "departures_by_hour",
        "Departures by hour",
        """
-- Average departures per day in each Pacific hour, over the complete service days.
SELECT
  route,
  hour(convert_timezone('America/Los_Angeles', departed_at)) AS pacific_hour,
  count(*) / (SELECT count(DISTINCT service_date) FROM gold_route_daily) AS departures_per_day
FROM gold_ferry_trips
WHERE route IS NOT NULL
  AND service_date IN (SELECT service_date FROM gold_route_daily)
GROUP BY ALL
""",
    ),
    (
        "fleet",
        "Fleet summary",
        """
SELECT
  vessel_name,
  vessel_class,
  mode(main_route) AS usual_route,
  count(*) AS days_reporting,
  count_if(trips > 0) AS days_sailing,
  sum(trips) AS sailings,
  round(sum(distance_km)) AS distance_km
FROM gold_vessel_daily
GROUP BY vessel_name, vessel_class
ORDER BY days_sailing DESC
""",
    ),
    (
        "fleet_days",
        "Ferries sailing per day",
        """
SELECT service_date, 'Sailing' AS status, count_if(trips > 0) AS ferries FROM gold_vessel_daily GROUP BY service_date
UNION ALL
SELECT service_date, 'Reporting, not sailing', count_if(trips = 0) FROM gold_vessel_daily GROUP BY service_date
""",
    ),
    (
        "delays_headline",
        "Slow crossings, all routes",
        """
SELECT count_if(is_slow) AS slow_crossings, round(100 * avg(CAST(is_slow AS INT)), 1) AS pct_slow
FROM gold_crossing_delays
""",
    ),
    (
        "delays_route",
        "Slow crossings per route",
        """
SELECT
  route,
  count(*) AS crossings,
  round(100 * avg(CAST(is_slow AS INT)), 1) AS pct_slow,
  round(avg(greatest(minutes_over_usual, 0)), 1) AS avg_minutes_lost
FROM gold_crossing_delays
GROUP BY route
ORDER BY pct_slow DESC
""",
    ),
    (
        "delays_hour",
        "Slow crossings per departure hour",
        """
SELECT departure_hour_pacific AS pacific_hour, round(100 * avg(CAST(is_slow AS INT)), 1) AS pct_slow
FROM gold_crossing_delays
GROUP BY departure_hour_pacific
""",
    ),
    (
        "delays_day",
        "Slow crossings per day",
        """
SELECT
  service_date,
  count(*) AS crossings,
  count_if(is_slow) AS slow_crossings,
  round(100 * avg(CAST(is_slow AS INT)), 1) AS pct_slow
FROM gold_crossing_delays
GROUP BY service_date
ORDER BY pct_slow DESC
""",
    ),
    (
        "wx_gusts",
        "Slow crossings by gust at departure",
        """
SELECT
  CASE
    WHEN gust_kn < 10 THEN 'a. under 10 knots'
    WHEN gust_kn < 20 THEN 'b. 10 to 20'
    WHEN gust_kn < 30 THEN 'c. 20 to 30'
    WHEN gust_kn < 40 THEN 'd. 30 to 40'
    ELSE 'e. 40 knots or more'
  END AS gusts,
  count(*) AS crossings,
  round(100 * avg(CAST(is_slow AS INT)), 1) AS pct_slow
FROM gold_crossing_weather
WHERE gust_kn IS NOT NULL
GROUP BY 1
""",
    ),
    (
        "wx_route_slow",
        "Slow crossings per route, calm and windy",
        """
SELECT
  route,
  round(100 * avg(CASE WHEN gust_kn < 20 THEN CAST(is_slow AS INT) END), 1) AS pct_slow_calm,
  round(100 * avg(CASE WHEN gust_kn >= 30 THEN CAST(is_slow AS INT) END), 1) AS pct_slow_windy,
  count_if(gust_kn >= 30) AS windy_crossings
FROM gold_crossing_weather
GROUP BY route
ORDER BY pct_slow_windy - pct_slow_calm DESC
""",
    ),
    (
        "wx_route_sailings",
        "Sailings run per route, by the day's strongest gust",
        """
SELECT
  route,
  round(avg(CASE WHEN max_gust_kn < 30 THEN pct_of_usual END), 1) AS pct_calm,
  round(avg(CASE WHEN max_gust_kn >= 30 AND max_gust_kn < 40 THEN pct_of_usual END), 1) AS pct_windy,
  round(avg(CASE WHEN max_gust_kn >= 40 THEN pct_of_usual END), 1) AS pct_storm,
  count_if(max_gust_kn >= 40) AS storm_days
FROM gold_route_weather_daily
GROUP BY route
ORDER BY pct_storm NULLS LAST
""",
    ),
    (
        "wx_storm_days",
        "Stormiest route days",
        """
SELECT service_date, route, max_gust_kn, trips, usual_trips, pct_of_usual
FROM gold_route_weather_daily
WHERE max_gust_kn >= 40
ORDER BY max_gust_kn DESC, pct_of_usual
""",
    ),
    (
        "ml_scores",
        "Model scores on the test months",
        """
SELECT
  max(CASE WHEN name = 'mae_baseline' THEN value END) AS mae_baseline,
  max(CASE WHEN name = 'mae_model' THEN value END) AS mae_model,
  max(CASE WHEN name = 'slow_rate' THEN 100 * value END) AS pct_slow,
  max(CASE WHEN name = 'slow_rate_riskiest_tenth' THEN 100 * value END) AS pct_slow_riskiest,
  max(CASE WHEN name = 'auc' THEN value END) AS auc
FROM ml_crossing_model_report
WHERE section = 'score'
""",
    ),
    (
        "ml_calibration",
        "Predicted against actual slow crossings, by risk",
        """
WITH ranked AS (
  SELECT slow_probability, is_slow, ntile(10) OVER (ORDER BY slow_probability) AS risk_tenth
  FROM ml_crossing_predictions
)
SELECT risk_tenth, 'Predicted' AS series, round(100 * avg(slow_probability), 1) AS pct_slow
FROM ranked
GROUP BY risk_tenth
UNION ALL
SELECT risk_tenth, 'Actual', round(100 * avg(CAST(is_slow AS INT)), 1)
FROM ranked
GROUP BY risk_tenth
""",
    ),
    (
        "ml_features",
        "What the slow-crossing model relies on",
        """
SELECT name AS feature, round(value, 3) AS auc_drop
FROM ml_crossing_model_report
WHERE section = 'feature'
""",
    ),
    (
        "ml_routes",
        "Average error per route, usual time against model",
        """
SELECT
  route,
  count(*) AS crossings,
  round(avg(abs(duration_minutes - baseline_minutes)), 2) AS error_usual,
  round(avg(abs(duration_minutes - predicted_minutes)), 2) AS error_model
FROM ml_crossing_predictions
GROUP BY route
ORDER BY error_usual DESC
""",
    ),
    (
        "ml_ferries",
        "Ferries against the other ferries on the same legs at the same hours",
        """
WITH peers AS (
  SELECT from_terminal_name, to_terminal_name, departure_hour_pacific, avg(CAST(is_slow AS INT)) AS peer_rate
  FROM ml_crossing_predictions
  GROUP BY ALL
)
SELECT
  vessel_name,
  count(*) AS crossings,
  round(100 * avg(CAST(is_slow AS INT)), 1) AS pct_slow,
  round(100 * avg(peer_rate), 1) AS pct_slow_same_legs_and_hours,
  round(100 * (avg(CAST(is_slow AS INT)) - avg(peer_rate)), 1) AS points_over
FROM ml_crossing_predictions
JOIN peers USING (from_terminal_name, to_terminal_name, departure_hour_pacific)
GROUP BY vessel_name
HAVING count(*) >= 300
ORDER BY points_over DESC
""",
    ),
    (
        "quality",
        "Data quality per loaded day",
        """
SELECT ais_date, bronze_rows, fleet_bronze_rows, wsf_positions, fleet_rows_kept_pct, vessels_reporting
FROM gold_data_quality_daily
""",
    ),
]


def field(name, expr=None):
    return {"name": name, "expression": expr or f"`{name}`"}


def chart(name, title, dataset, kind, x, y, color=None, version=3, sort_by=None):
    """x, y, color: (field_name, expression, scale, display_name)."""
    enc, fields = {}, []
    for axis, f in (("x", x), ("y", y), ("color", color)):
        if f is None:
            continue
        fname, expr, scale, label = f
        fields.append(field(fname, expr))
        e = {"fieldName": fname, "scale": {"type": scale}, "displayName": label}
        if axis == "y" and scale == "categorical" and sort_by:
            e["scale"]["sort"] = {"by": sort_by}
        if axis != "color":
            e["axis"] = {"title": label}
        enc[axis] = e
    return {
        "name": name,
        "queries": [
            {"name": "main_query", "query": {"datasetName": dataset, "disaggregated": False, "fields": fields}}
        ],
        "spec": {
            "version": version,
            "widgetType": kind,
            "encodings": enc,
            "frame": {"showTitle": True, "title": title},
        },
    }


def counter(name, title, column, dataset="headline"):
    f = f"sum({column})"
    return {
        "name": name,
        "queries": [
            {
                "name": "main_query",
                "query": {"datasetName": dataset, "disaggregated": False, "fields": [field(f, f"SUM(`{column}`)")]},
            }
        ],
        "spec": {
            "version": 2,
            "widgetType": "counter",
            "encodings": {
                "value": {
                    "fieldName": f,
                    "displayName": title,
                    "format": {
                        "type": "number-plain",
                        "abbreviation": "compact",
                        "decimalPlaces": {"type": "max", "places": 1},
                    },
                }
            },
            "frame": {"showTitle": True, "title": title},
        },
    }


COLUMN_DEFAULTS = {
    "visible": True,
    "alignContent": "left",
    "allowHTML": False,
    "allowSearch": False,
    "booleanValues": ["false", "true"],
    "highlightLinks": False,
    "imageHeight": "",
    "imageWidth": "",
    "imageTitleTemplate": "{{ @ }}",
    "imageUrlTemplate": "{{ @ }}",
    "linkOpenInNewTab": True,
    "linkTextTemplate": "{{ @ }}",
    "linkTitleTemplate": "{{ @ }}",
    "linkUrlTemplate": "{{ @ }}",
    "preserveWhitespace": False,
    "useMonospaceFont": False,
}


def table(name, title, dataset, columns):
    """columns: (field_name, display_name, kind) with kind string / integer / float."""
    cols = []
    for i, (fname, label, kind) in enumerate(columns):
        c = {
            "fieldName": fname,
            "displayName": label,
            "title": label,
            "type": kind,
            "order": 100000 + i,
            **COLUMN_DEFAULTS,
        }
        if kind == "string":
            c["displayAs"] = "string"
        else:
            c["displayAs"] = "number"
            c["alignContent"] = "right"
            c["numberFormat"] = "0,0" if kind == "integer" else "0,0.0"
        cols.append(c)
    return {
        "name": name,
        "queries": [
            {
                "name": "main_query",
                "query": {"datasetName": dataset, "disaggregated": True, "fields": [field(c[0]) for c in columns]},
            }
        ],
        "spec": {
            "version": 1,
            "widgetType": "table",
            "encodings": {"columns": cols},
            "allowHTMLByDefault": False,
            "condensed": True,
            "invisibleColumns": [],
            "itemsPerPage": 25,
            "paginationSize": "default",
            "withRowNumber": False,
            "frame": {"showTitle": True, "title": title},
        },
    }


def text(name, *paragraphs):
    return {"name": name, "multilineTextboxSpec": {"lines": [p + "\n" for p in paragraphs[:-1]] + [paragraphs[-1]]}}


def at(widget, x, y, w, h):
    return {"widget": widget, "position": {"x": x, "y": y, "width": w, "height": h}}


DAY = ("service_date", "`service_date`", "temporal", "Service day")
MONTH = ("monthly(service_date)", 'DATE_TRUNC("MONTH", `service_date`)', "temporal", "Month")
ROUTE = ("route", "`route`", "categorical", "Route")

overview = [
    at(
        text(
            "intro",
            "# Washington State Ferries in 2025",
            "Every crossing of the 21 WSF ferries in 2025, found in the AIS positions the vessels broadcast "
            "(public data from NOAA). A day is a WSF service day: 3 a.m. to 3 a.m. Pacific time. "
            "The first and last days of the year, which the data covers only in part, are left out.",
        ),
        0,
        0,
        6,
        2,
    ),
    at(counter("sailings", "Sailings in 2025", "sailings"), 0, 2, 2, 3),
    at(counter("ferries", "Ferries in service", "ferries"), 2, 2, 2, 3),
    at(counter("distance", "Kilometres sailed", "distance_km"), 4, 2, 2, 3),
    at(
        chart(
            "daily_sailings",
            "Sailings per day, all routes",
            "route_days",
            "line",
            DAY,
            ("sum(trips)", "SUM(`trips`)", "quantitative", "Sailings"),
        ),
        0,
        5,
        6,
        6,
    ),
    at(
        chart(
            "route_sailings",
            "Which routes sail most? Sailings per day",
            "route_days",
            "bar",
            ("avg(trips)", "AVG(`trips`)", "quantitative", "Sailings per day"),
            ROUTE,
            sort_by="x-reversed",
        ),
        0,
        11,
        3,
        7,
    ),
    at(
        chart(
            "monthly_by_route",
            "Summer adds sailings on some routes: sailings per day, by month",
            "route_days",
            "line",
            MONTH,
            ("avg(trips)", "AVG(`trips`)", "quantitative", "Sailings per day"),
            ROUTE,
        ),
        3,
        11,
        3,
        7,
    ),
]

routes_page = [
    at(
        table(
            "route_table",
            "Routes in 2025 (summer: June to August, winter: December to February)",
            "routes",
            [
                ("route", "Route", "string"),
                ("sailings_per_day", "Sailings/day", "float"),
                ("summer_sailings_per_day", "Summer", "float"),
                ("winter_sailings_per_day", "Winter", "float"),
                ("boats_per_day", "Boats", "float"),
                ("avg_crossing_minutes", "Crossing (min)", "float"),
                ("p90_crossing_minutes", "Slowest 10% (min)", "float"),
            ],
        ),
        0,
        0,
        6,
        6,
    ),
    at(
        chart(
            "by_hour",
            "When do the ferries leave? Departures per day by Pacific hour",
            "departures_by_hour",
            "bar",
            ("pacific_hour", "`pacific_hour`", "categorical", "Hour (Pacific)"),
            ("sum(departures_per_day)", "SUM(`departures_per_day`)", "quantitative", "Departures per day"),
            ROUTE,
        ),
        0,
        6,
        6,
        7,
    ),
    at(
        chart(
            "reliability",
            "How much longer the slowest 10% of crossings take (minutes over the average)",
            "route_days",
            "line",
            MONTH,
            ("avg(p90_extra_minutes)", "AVG(`p90_extra_minutes`)", "quantitative", "Minutes over the average"),
            ROUTE,
        ),
        0,
        13,
        6,
        7,
    ),
]

delays_page = [
    at(
        text(
            "delays_intro",
            "## Slow crossings",
            "A crossing is slow when it takes 5 minutes or more longer than the usual time of its leg (the median "
            "crossing time in one direction between two terminals, over 2025). The timetable is not in the data, "
            "so this is time lost at sea, by weather, traffic or waiting for a free slip, not a late departure.",
        ),
        0,
        0,
        6,
        2,
    ),
    at(counter("pct_slow", "Slow crossings (%)", "pct_slow", "delays_headline"), 0, 2, 3, 3),
    at(counter("slow_count", "Slow crossings in 2025", "slow_crossings", "delays_headline"), 3, 2, 3, 3),
    at(
        chart(
            "slow_by_route",
            "Which routes lose time? Share of slow crossings (%)",
            "delays_route",
            "bar",
            ("sum(pct_slow)", "SUM(`pct_slow`)", "quantitative", "Slow crossings (%)"),
            ROUTE,
            sort_by="x-reversed",
        ),
        0,
        5,
        3,
        7,
    ),
    at(
        chart(
            "slow_by_hour",
            "When? Share of slow crossings by departure hour (%)",
            "delays_hour",
            "bar",
            ("pacific_hour", "`pacific_hour`", "categorical", "Hour (Pacific)"),
            ("sum(pct_slow)", "SUM(`pct_slow`)", "quantitative", "Slow crossings (%)"),
        ),
        3,
        5,
        3,
        7,
    ),
    at(
        chart(
            "slow_by_day",
            "Share of slow crossings per day (%)",
            "delays_day",
            "line",
            DAY,
            ("sum(pct_slow)", "SUM(`pct_slow`)", "quantitative", "Slow crossings (%)"),
        ),
        0,
        12,
        6,
        6,
    ),
    at(
        table(
            "worst_days",
            "The days with the most slow crossings",
            "delays_day",
            [
                ("service_date", "Service day", "string"),
                ("crossings", "Crossings", "integer"),
                ("slow_crossings", "Slow", "integer"),
                ("pct_slow", "Slow (%)", "float"),
            ],
        ),
        0,
        18,
        6,
        8,
    ),
]

weather_page = [
    at(
        text(
            "weather_intro",
            "## Does the weather matter?",
            "Hourly wind, gusts and rain for 2025 at the middle of each route, from the Open-Meteo historical "
            "archive (reanalysis, about 25 km cells; CC BY 4.0). Each crossing gets the hour it departed in, each "
            "route day the hours of its service day. A day's usual number of sailings is the median for that route "
            "on that weekday in that quarter. Fog is not in the archive.",
        ),
        0,
        0,
        6,
        2,
    ),
    at(
        chart(
            "slow_by_gust",
            "Slow crossings by gust strength at departure (%)",
            "wx_gusts",
            "bar",
            ("gusts", "`gusts`", "categorical", "Gusts at departure"),
            ("sum(pct_slow)", "SUM(`pct_slow`)", "quantitative", "Slow crossings (%)"),
        ),
        0,
        2,
        3,
        7,
    ),
    at(
        table(
            "slow_by_route_wind",
            "Slow crossings (%) per route: gusts under 20 knots and 30 knots or more",
            "wx_route_slow",
            [
                ("route", "Route", "string"),
                ("pct_slow_calm", "Calm", "float"),
                ("pct_slow_windy", "Windy", "float"),
                ("windy_crossings", "Windy crossings", "integer"),
            ],
        ),
        3,
        2,
        3,
        7,
    ),
    at(
        table(
            "sailings_by_gust",
            "Sailings run, as % of a usual day, by the day's strongest gust",
            "wx_route_sailings",
            [
                ("route", "Route", "string"),
                ("pct_calm", "Under 30 kn", "float"),
                ("pct_windy", "30 to 40 kn", "float"),
                ("pct_storm", "40 kn or more", "float"),
                ("storm_days", "Days of 40 kn or more", "integer"),
            ],
        ),
        0,
        9,
        6,
        6,
    ),
    at(
        table(
            "storm_days",
            "The stormiest days: gusts of 40 knots or more",
            "wx_storm_days",
            [
                ("service_date", "Service day", "string"),
                ("route", "Route", "string"),
                ("max_gust_kn", "Strongest gust (kn)", "float"),
                ("trips", "Sailings", "integer"),
                ("usual_trips", "Usual", "float"),
                ("pct_of_usual", "% of usual", "float"),
            ],
        ),
        0,
        15,
        6,
        9,
    ),
]

predictions_page = [
    at(
        text(
            "ml_intro",
            "## Can a crossing's time be predicted when the ferry leaves?",
            "Two models, trained on January to September 2025 and tested on October to December, which they never "
            "saw: one predicts the crossing time, the other the chance of a slow crossing (5 minutes or more over the "
            "usual time of its leg). They know the leg, the ferry, the hour and weekday and the ferry's previous "
            "crossing that day, all known when it leaves, and the weather of the hour it leaves in. The usual time is "
            "the leg's median in the training months, so slow here can differ slightly from the Delays page, which "
            "uses the whole year. A model trained without the weather scores the same.",
        ),
        0,
        0,
        6,
        3,
    ),
    at(counter("ml_mae_usual", "Average error of the usual time (min)", "mae_baseline", "ml_scores"), 0, 3, 3, 2),
    at(counter("ml_mae_model", "Average error of the model (min)", "mae_model", "ml_scores"), 3, 3, 3, 2),
    at(counter("ml_slow_all", "Slow crossings, all (%)", "pct_slow", "ml_scores"), 0, 5, 3, 2),
    at(
        counter(
            "ml_riskiest", "Slow crossings in the tenth the model rates riskiest (%)", "pct_slow_riskiest", "ml_scores"
        ),
        3,
        5,
        3,
        2,
    ),
    at(
        chart(
            "ml_calibration",
            "Slow crossings (%) by predicted risk, from the safest tenth to the riskiest",
            "ml_calibration",
            "line",
            ("risk_tenth", "`risk_tenth`", "quantitative", "Tenth of crossings by predicted risk"),
            ("sum(pct_slow)", "SUM(`pct_slow`)", "quantitative", "Slow crossings (%)"),
            ("series", "`series`", "categorical", "Series"),
        ),
        0,
        7,
        3,
        7,
    ),
    at(
        chart(
            "ml_features",
            "What the risk model relies on (drop in AUC when shuffled)",
            "ml_features",
            "bar",
            ("sum(auc_drop)", "SUM(`auc_drop`)", "quantitative", "Drop in AUC"),
            ("feature", "`feature`", "categorical", "Feature"),
            sort_by="x-reversed",
        ),
        3,
        7,
        3,
        7,
    ),
    at(
        table(
            "ml_routes",
            "Average error per route (minutes): usual time against model",
            "ml_routes",
            [
                ("route", "Route", "string"),
                ("crossings", "Crossings", "integer"),
                ("error_usual", "Usual time", "float"),
                ("error_model", "Model", "float"),
            ],
        ),
        0,
        14,
        3,
        7,
    ),
    at(
        table(
            "ml_ferries",
            "Slow crossings (%) per ferry, against other ferries on the same legs at the same hours",
            "ml_ferries",
            [
                ("vessel_name", "Ferry", "string"),
                ("crossings", "Crossings", "integer"),
                ("pct_slow", "Ferry", "float"),
                ("pct_slow_same_legs_and_hours", "Same legs and hours", "float"),
                ("points_over", "Difference", "float"),
            ],
        ),
        3,
        14,
        3,
        7,
    ),
]

fleet_page = [
    at(
        chart(
            "days_sailing",
            "Days in service per ferry",
            "fleet",
            "bar",
            ("sum(days_sailing)", "SUM(`days_sailing`)", "quantitative", "Days with at least one sailing"),
            ("vessel_name", "`vessel_name`", "categorical", "Ferry"),
            ("vessel_class", "`vessel_class`", "categorical", "Class"),
            sort_by="x-reversed",
        ),
        0,
        0,
        3,
        8,
    ),
    at(
        chart(
            "distance_per_ferry",
            "Kilometres sailed per ferry",
            "fleet",
            "bar",
            ("sum(distance_km)", "SUM(`distance_km`)", "quantitative", "Kilometres"),
            ("vessel_name", "`vessel_name`", "categorical", "Ferry"),
            ("vessel_class", "`vessel_class`", "categorical", "Class"),
            sort_by="x-reversed",
        ),
        3,
        0,
        3,
        8,
    ),
    at(
        chart(
            "fleet_days",
            "Ferries sailing, and ferries reporting without sailing, per day",
            "fleet_days",
            "bar",
            DAY,
            ("sum(ferries)", "SUM(`ferries`)", "quantitative", "Ferries"),
            ("status", "`status`", "categorical", "Status"),
        ),
        0,
        8,
        6,
        6,
    ),
    at(
        table(
            "fleet_table",
            "The fleet in 2025",
            "fleet",
            [
                ("vessel_name", "Ferry", "string"),
                ("vessel_class", "Class", "string"),
                ("usual_route", "Usual route", "string"),
                ("days_reporting", "Days reporting", "integer"),
                ("days_sailing", "Days sailing", "integer"),
                ("sailings", "Sailings", "integer"),
                ("distance_km", "Kilometres", "integer"),
            ],
        ),
        0,
        14,
        6,
        9,
    ),
]

quality_page = [
    at(
        text(
            "quality_intro",
            "## Can these numbers be trusted?",
            "One row per day loaded from NOAA (UTC days). Bronze holds every passenger vessel; silver keeps the "
            "21 WSF ferries, without duplicates, unreadable rows, positions outside Puget Sound and lone positions "
            "far off a ferry's track. A day with few ferries reporting has fewer sailings because of missing "
            "data, not missing ferries.",
        ),
        0,
        0,
        6,
        2,
    ),
    at(
        chart(
            "kept",
            "Share of the fleet's bronze rows kept in silver (%)",
            "quality",
            "line",
            ("ais_date", "`ais_date`", "temporal", "Day (UTC)"),
            ("avg(fleet_rows_kept_pct)", "AVG(`fleet_rows_kept_pct`)", "quantitative", "% kept"),
        ),
        0,
        2,
        3,
        6,
    ),
    at(
        chart(
            "reporting",
            "Ferries reporting a position",
            "quality",
            "line",
            ("ais_date", "`ais_date`", "temporal", "Day (UTC)"),
            ("sum(vessels_reporting)", "SUM(`vessels_reporting`)", "quantitative", "Ferries"),
        ),
        3,
        2,
        3,
        6,
    ),
    at(
        chart(
            "positions",
            "WSF positions kept per day",
            "quality",
            "line",
            ("ais_date", "`ais_date`", "temporal", "Day (UTC)"),
            ("sum(wsf_positions)", "SUM(`wsf_positions`)", "quantitative", "Positions"),
        ),
        0,
        8,
        6,
        6,
    ),
]

dashboard = {
    "datasets": [{"name": n, "displayName": d, "queryLines": lines(q)} for n, d, q in DATASETS],
    "pages": [
        {"name": "overview", "displayName": "2025 at a glance", "pageType": "PAGE_TYPE_CANVAS", "layout": overview},
        {"name": "routes", "displayName": "Routes", "pageType": "PAGE_TYPE_CANVAS", "layout": routes_page},
        {"name": "delays", "displayName": "Delays", "pageType": "PAGE_TYPE_CANVAS", "layout": delays_page},
        {"name": "weather", "displayName": "Weather", "pageType": "PAGE_TYPE_CANVAS", "layout": weather_page},
        {
            "name": "predictions",
            "displayName": "Predictions",
            "pageType": "PAGE_TYPE_CANVAS",
            "layout": predictions_page,
        },
        {"name": "fleet", "displayName": "Fleet", "pageType": "PAGE_TYPE_CANVAS", "layout": fleet_page},
        {"name": "quality", "displayName": "Data quality", "pageType": "PAGE_TYPE_CANVAS", "layout": quality_page},
    ],
}
with open("src/dashboard/ferries.lvdash.json", "w") as f:
    json.dump(dashboard, f, indent=2)
    f.write("\n")
print("widgets", sum(len(p["layout"]) for p in dashboard["pages"]), "datasets", len(DATASETS))
