"""Fail if any model, source or column the warehouse actually has is undocumented.

Runs `dbt docs generate` (which reads the built tables into target/catalog.json) and
checks that every model has a description and every column in the catalog has one in
the YAML. The sources are files, not tables, so their real columns are read with
DuckDB and checked the same way. Run after dbt build, from any folder.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb

ANALYTICS = Path(__file__).resolve().parent


def main() -> int:
    env = dict(os.environ, DBT_PROFILES_DIR=str(ANALYTICS))
    dbt = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if subprocess.run([str(dbt), "docs", "generate", "--quiet"], cwd=ANALYTICS, env=env).returncode:
        print("dbt docs generate failed")
        return 1
    os.chdir(ANALYTICS)  # the sources' file paths are relative to analytics/
    catalog = json.loads((ANALYTICS / "target" / "catalog.json").read_text(encoding="utf-8"))
    manifest = json.loads((ANALYTICS / "target" / "manifest.json").read_text(encoding="utf-8"))
    documented = {**manifest["nodes"], **manifest["sources"]}

    missing, objects, columns = [], 0, 0
    for unique_id, entry in {**catalog["nodes"], **catalog["sources"]}.items():
        node = documented[unique_id]
        objects += 1
        if not node.get("description", "").strip():
            missing.append(f"{unique_id}: no description")
        described = {name.lower(): col.get("description", "").strip() for name, col in node["columns"].items()}
        for column in entry["columns"]:
            columns += 1
            if not described.get(column.lower()):
                missing.append(f"{unique_id}.{column}: no description")

    con = duckdb.connect()
    for unique_id, node in manifest["sources"].items():
        objects += 1
        if not node.get("description", "").strip():
            missing.append(f"{unique_id}: no description")
        described = {name.lower(): col.get("description", "").strip() for name, col in node["columns"].items()}
        location = node["meta"]["external_location"]
        for column, *_ in con.execute(f"DESCRIBE SELECT * FROM {location}").fetchall():
            columns += 1
            if not described.get(column.lower()):
                missing.append(f"{unique_id}.{column}: no description")
    con.close()

    print(json.dumps({"objects": objects, "columns": columns, "undocumented": missing}, indent=2))
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
