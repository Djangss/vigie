import duckdb

from vigie.config import Settings

NAMESPACES = ("staged", "modeled", "reference")


def _q(v: str | None) -> str:
    return "'" + (v or "").replace("'", "''") + "'"


def connect(settings: Settings, memory_limit: str = "1GB") -> duckdb.DuckDBPyConnection:
    """DuckDB with the Lakekeeper catalog attached as `lake` and S3 secrets for raw and lake buckets."""
    s = settings
    missing = [n for n in ("s3_lake_bucket", "s3_lake_endpoint", "catalog_uri", "s3_endpoint") if not getattr(s, n)]
    if missing:
        raise ValueError(f"lake settings missing: {', '.join(missing)} (set S3_LAKE_BUCKET, S3_LAKE_ENDPOINT, CATALOG_URI, S3_ENDPOINT)")
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")  # ingest_hour truncation must be UTC
    con.execute(f"SET memory_limit = {_q(memory_limit)}; SET threads = 2")
    con.execute("LOAD httpfs; LOAD iceberg")
    # Raw (fsn1) and lake (nbg1) live on different endpoints: one secret per bucket, same keys
    for name, bucket, endpoint in (("raw", s.s3_bucket, s.s3_endpoint), ("lake", s.s3_lake_bucket, s.s3_lake_endpoint)):
        con.execute(
            f"CREATE SECRET {name} (TYPE s3, KEY_ID {_q(s.s3_access_key)}, SECRET {_q(s.s3_secret_key)}, "
            f"ENDPOINT {_q((endpoint or '').rpartition('://')[2])}, REGION {_q(s.s3_region or 'eu-central')}, "
            f"SCOPE {_q(f's3://{bucket}')})"
        )
    # Hetzner has no STS, so no vended credentials: DuckDB reads and writes with the lake secret.
    # PURGE_REQUESTED: without it DROP TABLE leaves the table's files in the bucket.
    con.execute(
        f"ATTACH 'vigie' AS lake (TYPE iceberg, URI {_q(s.catalog_uri)}, "
        "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', PURGE_REQUESTED true)"
    )
    return con


def ensure_namespaces(con: duckdb.DuckDBPyConnection) -> None:
    for ns in NAMESPACES:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS lake.{ns}")
