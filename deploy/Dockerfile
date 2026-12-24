FROM python:3.12-slim AS vigie
COPY --from=astral/uv:0.12.22 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY config ./config
COPY dbt/seeds/dim_port.csv ./dbt/seeds/dim_port.csv
RUN uv sync --frozen --no-dev
ENTRYPOINT ["/app/.venv/bin/python", "-m", "vigie"]

# Lakehouse image (dagster, dbt, duckdb): kept out of the 256m ingest image
FROM vigie AS lake
RUN uv sync --frozen --no-dev --group lake \
 && .venv/bin/python -c "import duckdb; [duckdb.install_extension(e) for e in ('httpfs', 'iceberg')]"
# dbt project + manifest for dagster-dbt (parse needs no catalog: target `local`)
COPY dbt ./dbt
RUN DBT_TARGET=local .venv/bin/dbt parse --project-dir dbt --profiles-dir dbt
