"""Pure SQL builders: raw archive Parquet -> typed staged rows. Run with DuckDB; no I/O here."""

from vigie.config import Region
from vigie.lake.regions_sql import region_case

TABLES = {
    "ais_position": "raw.ais",
    "ais_static": "raw.ais",
    "adsb_state": "raw.adsb",
    "adsb_history": "history.adsb",  # adsb.lol history backfill, same payload shape as live (ops/adsblol_history.py)
    "gdelt_event": "raw.gdelt",
    "signal_gps_jamming": "signal.gps_jamming",
    "signal_ais_gap": "signal.ais_gap",
    "signal_loitering": "signal.loitering",
    "signal_rendezvous": "signal.rendezvous",
    "signal_military_air": "signal.military_air",
}

# results of vigie.signals: flat payloads that already carry their region; rows without the first column are not staged
SIGNALS = {
    "signal_gps_jamming": {"cell": "VARCHAR", "hour": "TIMESTAMPTZ", "region": "VARCHAR", "n_aircraft": "INT", "n_bad": "INT",
                           "n_lost_gps": "INT", "minutes_heard": "INT", "rules_version": "INT"},
    "signal_ais_gap": {"mmsi": "BIGINT", "event": "VARCHAR", "gap_start": "TIMESTAMPTZ", "region": "VARCHAR", "start_lat": "DOUBLE",
                       "start_lon": "DOUBLE", "start_sog": "DOUBLE", "start_cog": "DOUBLE", "confidence": "VARCHAR", "reason": "VARCHAR",
                       "habitual_rate": "DOUBLE", "n_neighbours": "INT", "n_co_silent": "INT", "gap_end": "TIMESTAMPTZ", "end_lat": "DOUBLE",
                       "end_lon": "DOUBLE", "end_region": "VARCHAR", "distance_nm": "DOUBLE", "implied_speed_kn": "DOUBLE",
                       "end_uncertain": "BOOLEAN", "rules_version": "INT"},
    "signal_loitering": {"mmsi": "BIGINT", "event": "VARCHAR", "start_time": "TIMESTAMPTZ", "end_time": "TIMESTAMPTZ", "region": "VARCHAR",
                         "ship_type": "INT", "lat": "DOUBLE", "lon": "DOUBLE", "box_km": "DOUBLE", "wpi_number": "INT", "port_km": "DOUBLE",
                         "mean_sog": "DOUBLE", "n_fixes": "INT", "confidence": "VARCHAR", "reason": "VARCHAR", "vessel_days_heard": "INT",
                         "end_uncertain": "BOOLEAN", "rules_version": "INT"},
    "signal_rendezvous": {"mmsi_1": "BIGINT", "mmsi_2": "BIGINT", "event": "VARCHAR", "start_time": "TIMESTAMPTZ", "end_time": "TIMESTAMPTZ",
                          "region": "VARCHAR", "ship_type_1": "INT", "ship_type_2": "INT", "lat": "DOUBLE", "lon": "DOUBLE", "box_km": "DOUBLE",
                          "wpi_number": "INT", "port_km": "DOUBLE", "min_distance_m": "INT", "mean_distance_m": "INT",
                          "hours_since_moving": "DOUBLE", "n_fixes": "INT", "confidence": "VARCHAR", "reason": "VARCHAR",
                          "vessel_days_heard": "INT", "end_uncertain": "BOOLEAN", "rules_version": "INT"},
    "signal_military_air": {"hour": "TIMESTAMPTZ", "region": "VARCHAR", "n_aircraft": "INT", "minutes_heard": "INT", "rules_version": "INT"},
}

ADSB = ("adsb_state", "adsb_history")

# readsb dbFlags: 1 military, 2 interesting, 4 PIA, 8 LADD (privacy programs: never staged)
# https://github.com/wiedehopf/readsb/blob/dev/README-json.md
PRIVACY_MASK = 4 | 8

POSITION_TYPES = ("PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport")
STATIC_TYPES = ("ShipStaticData", "StaticDataReport")

_DEDUP = (
    'SELECT * FROM read_parquet({g}) QUALIFY row_number() OVER (PARTITION BY partition, "offset" ORDER BY ingested_at) = 1'
)


def _q(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _in(types: tuple[str, ...]) -> str:
    return ", ".join(_q(t) for t in types)


def _j(path: str, cast: str | None = None) -> str:
    e = f"json_extract_string(value, '$.payload.{path}')"
    return f"TRY_CAST({e} AS {cast})" if cast else e


def _msg(field: str, cast: str | None = None) -> str:
    """AIS field from whichever Message.<type> body carries it."""
    e = "coalesce(" + ", ".join(_j(f"Message.{t}.{field}") for t in (*POSITION_TYPES, *STATIC_TYPES)) + ")"
    return f"TRY_CAST({e} AS {cast})" if cast else e


def _clean(e: str) -> str:  # aisstream pads names with spaces and '@'
    return f"NULLIF(trim({e}, ' @'), '')"


def _ais_time() -> str:  # Go format: '2026-11-20 21:11:36.54977102 +0000 UTC', seconds kept
    return f"try_strptime(substr({_j('MetaData.time_utc')}, 1, 19), '%Y-%m-%d %H:%M:%S') AT TIME ZONE 'UTC'"


def _cols(table: str) -> str:
    if table in SIGNALS:
        return ", ".join(f"{_j(c, t)} AS {c}" for c, t in SIGNALS[table].items())
    if table == "ais_position":
        return f"""{_j("MetaData.MMSI", "BIGINT")} AS mmsi, {_j("MessageType")} AS msg_type,
  {_msg("Latitude", "DOUBLE")} AS lat, {_msg("Longitude", "DOUBLE")} AS lon,
  {_msg("Sog", "DOUBLE")} AS sog, {_msg("Cog", "DOUBLE")} AS cog,
  {_msg("TrueHeading", "INT")} AS true_heading, {_msg("NavigationalStatus", "INT")} AS nav_status,
  {_ais_time()} AS event_time"""
    if table == "ais_static":
        a, b = "Message.StaticDataReport.ReportA", "Message.StaticDataReport.ReportB"
        s = "Message.ShipStaticData"

        # StaticDataReport carries both parts, zero-filled: take a part's fields only when it is the part sent and Valid
        pa = f"({_j('Message.StaticDataReport.PartNumber')} = 'false' AND {_j(f'{a}.Valid')} = 'true')"
        pb = f"({_j('Message.StaticDataReport.PartNumber')} = 'true' AND {_j(f'{b}.Valid')} = 'true')"

        def f(field, cast=None, rep=None):
            e = f"coalesce({_j(f'{s}.{field}')}, CASE WHEN {pb} THEN {_j(f'{b}.{rep or field}')} END)"
            return f"TRY_CAST({e} AS {cast})" if cast else e

        def dim(k):
            return f(f"Dimension.{k}", "INT")

        return f"""{_j("MetaData.MMSI", "BIGINT")} AS mmsi, {_j("MessageType")} AS msg_type,
  NULLIF({f("ImoNumber", "BIGINT")}, 0) AS imo,
  {_clean(f"coalesce({_j(f'{s}.Name')}, CASE WHEN {pa} THEN {_j(f'{a}.Name')} END)")} AS name,
  {_clean(f("CallSign"))} AS call_sign,
  {f("Type", "INT", "ShipType")} AS ship_type,
  {_clean(_j(f"{s}.Destination"))} AS destination,
  {_j(f"{s}.MaximumStaticDraught", "DOUBLE")} AS draught,
  {dim("A")} AS dim_a, {dim("B")} AS dim_b, {dim("C")} AS dim_c, {dim("D")} AS dim_d,
  {_j("MetaData.latitude", "DOUBLE")} AS lat, {_j("MetaData.longitude", "DOUBLE")} AS lon,
  {_ais_time()} AS event_time"""
    if table in ADSB:

        def a(k, cast=None):
            return _j(f"ac.{k}", cast)

        return f"""{a("hex")} AS hex,
  CASE WHEN {_j("url")} LIKE '%/v2/mil' THEN 'mil' ELSE 'point' END AS feed,
  trim({a("flight")}) AS flight, {a("r")} AS registration, {a("t")} AS type_code,
  {a("desc")} AS description, {a("category")} AS category,
  (coalesce({a("dbFlags", "INT")}, 0) & 1) = 1 AS military,
  {a("lat", "DOUBLE")} AS lat, {a("lon", "DOUBLE")} AS lon,
  {a("alt_baro", "INT")} AS alt_baro_ft, coalesce({a("alt_baro")} = 'ground', false) AS on_ground,
  {a("alt_geom", "INT")} AS alt_geom_ft, {a("gs", "DOUBLE")} AS gs, {a("track", "DOUBLE")} AS track,
  {a("squawk")} AS squawk, {a("nic", "INT")} AS nic, {a("nac_p", "INT")} AS nac_p, {a("sil", "INT")} AS sil,
  {a("gva", "INT")} AS gva, {a("nic_baro", "INT")} AS nic_baro, {a("gpsOkBefore", "DOUBLE")} AS gps_ok_before,
  to_timestamp(({_j("now", "BIGINT")} - round(coalesce({a("seen_pos", "DOUBLE")}, 0) * 1000)) / 1000.0) AS event_time"""
    if table == "gdelt_event":

        def r(i, cast=None):
            return _j(f"row[{i}]", cast)

        names = {
            "global_event_id": (0, "BIGINT"), "sql_date": (1, "INT"), "actor1_code": (5, None), "actor1_name": (6, None),
            "actor1_country": (7, None), "actor2_code": (15, None), "actor2_name": (16, None),
            "actor2_country": (17, None), "event_code": (26, None), "event_root_code": (28, None),
            "quad_class": (29, "INT"), "goldstein": (30, "DOUBLE"), "num_mentions": (31, "INT"),
            "avg_tone": (34, "DOUBLE"), "action_geo_name": (52, None), "action_geo_country": (53, None),
            "lat": (56, "DOUBLE"), "lon": (57, "DOUBLE"), "date_added": (59, "BIGINT"), "source_url": (60, None),
        }  # 0-based indices of the GDELT 2.0 export row
        cols = ",\n  ".join(f"{r(i, c)} AS {n}" for n, (i, c) in names.items())
        return f"""{cols},
  try_strptime({r(59)}, '%Y%m%d%H%M%S') AT TIME ZONE 'UTC' AS event_time"""
    raise KeyError(table)


def _private() -> str:  # missing dbFlags = 0; a present value that is not an int fails closed
    f = _j("ac.dbFlags")
    return f"({f} IS NOT NULL AND (TRY_CAST({f} AS INT) IS NULL OR TRY_CAST({f} AS INT) & {PRIVACY_MASK} != 0))"


# rows the staged table takes; its complement within the topic is "excluded"
def _taken(table: str) -> str:
    if table in SIGNALS:
        return f"{_j(next(iter(SIGNALS[table])))} IS NOT NULL"
    if table == "ais_position":
        return f"{_j('MessageType')} IN ({_in(POSITION_TYPES)})"
    if table == "ais_static":
        return f"{_j('MessageType')} IN ({_in(STATIC_TYPES)})"
    if table in ADSB:
        return f"{_j('ac.hex')} IS NOT NULL AND NOT ({_private()})"
    return "json_array_length(json_extract(value, '$.payload.row')) = 61"


def select_sql(table: str, raw_glob: str, regions: list[Region]) -> str:
    g = _q(raw_glob)
    return f"""WITH raw AS ({_DEDUP.format(g=g)}),
x AS (SELECT date_trunc('hour', ingested_at) AS ingest_hour, ingested_at,
  partition AS src_partition, "offset" AS src_offset,
  {_cols(table)}
FROM raw WHERE {_taken(table)})
SELECT *{"" if table in SIGNALS else f', {region_case(regions, "lat", "lon")} AS region'} FROM x"""


def excluded_sql(table: str, raw_glob: str) -> str:
    privacy = f"count(*) FILTER (WHERE {_privacy_hit(table)})"
    taken = " OR ".join(f"({_taken(t)})" for t in TABLES if TABLES[t] == TABLES[table])
    return f"""WITH raw AS ({_DEDUP.format(g=_q(raw_glob))})
SELECT {privacy}::BIGINT AS excluded_privacy, count(*) FILTER (WHERE NOT coalesce({taken}, false) AND NOT coalesce({_privacy_hit(table)}, false))::BIGINT AS skipped_type FROM raw"""


def _privacy_hit(table: str) -> str:
    if table not in ADSB:
        return "false"
    return f"{_j('ac.hex')} IS NOT NULL AND {_private()}"


def raw_unique_sql(raw_glob: str) -> str:
    return f'SELECT count(*)::BIGINT AS n FROM (SELECT DISTINCT partition, "offset" FROM read_parquet({_q(raw_glob)}))'
