"""Logfire -> DuckDB pipeline.

Pulls data from the Pydantic Logfire Query API (https://logfire-eu.pydantic.dev/v1/)
into a local DuckDB database via dlt's REST API source.

The primary resource ``query`` issues a SQL query against Logfire and loads each
returned row into a table named ``query`` inside the ``logfire_data`` dataset.

Run the first load (one page, fresh dataset) with::

    uv run python logfire_pipeline.py

The read token is loaded from the ``LOGFIRE_TOKEN`` env var (set in a local
``.env`` file consumed by ``load_dotenv()``). Do not check the token into git.
"""

import os

from dotenv import load_dotenv

load_dotenv()
from typing import Any

import dlt
from dlt.sources.rest_api import RESTAPIConfig, rest_api_resources


@dlt.source(name="logfire")
def logfire_source(
    read_token: str = dlt.secrets.value,
) -> Any:
    """Load Logfire query results into DuckDB.

    Args:
        read_token: Logfire read token. Pass it explicitly (e.g. from the
            ``LOGFIRE_TOKEN`` env var); otherwise dlt will resolve it from
            ``[sources.logfire].read_token`` in ``secrets.toml``.

    Examples:
        >>> pipeline.run(logfire_source())  # use secrets.toml
        >>> pipeline.run(logfire_source(read_token=os.environ["LOGFIRE_TOKEN"]))
    """
    config: RESTAPIConfig = {
        "client": {
            "base_url": "https://logfire-us.pydantic.dev/v1/",
            "auth": {
                "type": "bearer",
                "token": read_token,
            },
        },
        "resources": [
            {
                "name": "query",
                "table_name": "query",
                "write_disposition": "replace",
                "endpoint": {
                    "path": "query",
                    "method": "GET",
                    "params": {
                        "sql": "SELECT * FROM records LIMIT 100",
                        "json_rows": "true",
                    },
                    "data_selector": "rows",
                },
            },
        ],
    }
    yield from rest_api_resources(config)


def load_logfire() -> None:
    """Run the Logfire pipeline into a fresh dataset."""
    pipeline = dlt.pipeline(
        pipeline_name="logfire_pipeline",
        destination="duckdb",
        dataset_name="agent_traces",
        # dev_mode=True => drops all tables on every run inside the dataset,
        # so a schema change doesn't trip up dev. Flip to False once the
        # dataset is stable and you want subsequent runs to only load new data.
        dev_mode=True,
    )

    # Pass the token from the LOGFIRE_TOKEN env var (loaded by load_dotenv).
    # Any of: explicit, orchestrator-set, or a .env file in the project root.
    load_info = pipeline.run(logfire_source(read_token=os.environ.get("LOGFIRE_TOKEN")))
    print(load_info)  # noqa: T201


if __name__ == "__main__":
    load_logfire()
