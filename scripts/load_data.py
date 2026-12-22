# /// script
# dependencies = ["duckdb>=1.4,<2"]
# ///
"""Load one raw batch into DuckDB. Run dbt build after batch 1 before loading batch 2."""

import argparse
import hashlib
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]


def sha256_file(path: Path) -> str:
    """Calculate the SHA-256 fingerprint of a CSV file.

    Args:
        path (Path): Path to the source file.

    Returns:
        str: Hexadecimal SHA-256 digest of the file bytes.
    """
    digest = hashlib.sha256()
    # Stream the file so memory use stays bounded for large exports.
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_batch(conn: duckdb.DuckDBPyConnection, batch: int) -> None:
    """Load one batch into the raw tables and record its completion.

    Args:
        conn (duckdb.DuckDBPyConnection): Open DuckDB connection with a
            transaction managed by the caller.
        batch (int): Batch number, either 1 for the initial load or 2 for
            the next set of changes.

    Returns:
        None. A batch with matching file fingerprints is skipped.

    Raises:
        SystemExit: If the batch is out of order, has changed, or has no saved manifest.
    """
    folder = ROOT / "data" / f"batch_{batch}"

    # Track completed batches in the same database as the raw data.
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE TABLE IF NOT EXISTS raw.loaded_batches (batch_id INTEGER PRIMARY KEY)")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS raw.file_manifest (
            batch_id INTEGER,
            file_name VARCHAR,
            sha256 VARCHAR NOT NULL,
            row_count BIGINT NOT NULL,
            PRIMARY KEY (batch_id, file_name)
        )
    """)

    # Finance is a shared reference file loaded with batch 1.
    files = {
        table: folder / f"{table}.csv"
        for table in ("cdc_orders", "cdc_payments", "customers")
    }
    if batch == 1:
        files["finance_daily_revenue"] = ROOT / "data" / "finance_daily_revenue.csv"

    completed = conn.execute("SELECT batch_id FROM raw.loaded_batches").fetchall()
    loaded_batches = {row[0] for row in completed}
    if batch == 2 and 1 not in loaded_batches:
        raise SystemExit("Load batch 1 and run dbt build before loading batch 2.")

    # Verify every input before writing data or replacing the customer export.
    for path in files.values():
        if not path.is_file():
            raise SystemExit(f"Batch {batch} input file is missing: {path.name}")
    hashes = {path.name: sha256_file(path) for path in files.values()}
    if batch in loaded_batches:
        saved = dict(conn.execute(
            "SELECT file_name, sha256 FROM raw.file_manifest WHERE batch_id = ?",
            [batch],
        ).fetchall())
        if not saved:
            raise SystemExit(
                f"Batch {batch} was loaded without a manifest and cannot be verified. "
                "Use a fresh database to rebuild from batch 1."
            )
        changed = sorted(
            name for name in hashes.keys() | saved.keys()
            if hashes.get(name) != saved.get(name)
        )
        if changed:
            raise SystemExit(f"Batch {batch} files changed: {', '.join(changed)}")
        print(f"Batch {batch} files match the manifest. Skipping.")
        return

    # Keep source values as text. The dbt staging models own type conversions.
    for table in ("cdc_orders", "cdc_payments"):
        path = str(files[table])
        # Preserve every event, including duplicates, and tag its arrival batch.
        if batch == 1:
            conn.execute(
                f"CREATE TABLE raw.{table} AS SELECT *, 1 AS batch_id "
                "FROM read_csv(?, header=true, all_varchar=true)",
                [path],
            )
        else:
            # Batch 2 introduces gateway. Existing payment rows get NULL.
            if table == "cdc_payments":
                conn.execute("ALTER TABLE raw.cdc_payments ADD COLUMN gateway VARCHAR")

            # Match columns by name so CSV column order can change safely.
            conn.execute(
                f"INSERT INTO raw.{table} BY NAME SELECT *, 2 AS batch_id "
                "FROM read_csv(?, header=true, all_varchar=true)",
                [path],
            )

    # Each export replaces all customers. Snapshot batch 1 in dbt before loading batch 2.
    conn.execute(
        "CREATE OR REPLACE TABLE raw.customers AS "
        "SELECT * FROM read_csv(?, header=true, all_varchar=true)",
        [str(files["customers"])],
    )

    # Finance supplies one reference file covering both batches.
    if batch == 1:
        conn.execute(
            "CREATE TABLE raw.finance_daily_revenue AS "
            "SELECT * FROM read_csv(?, header=true, all_varchar=true)",
            [str(files["finance_daily_revenue"])],
        )

    # Record counts for this delivery. CDC tables retain rows from earlier batches.
    for table, path in files.items():
        count_sql = f"SELECT count(*) FROM raw.{table}"
        if table in ("cdc_orders", "cdc_payments"):
            row_count = conn.execute(count_sql + " WHERE batch_id = ?", [batch]).fetchone()[0]
        else:
            row_count = conn.execute(count_sql).fetchone()[0]
        conn.execute(
            "INSERT INTO raw.file_manifest VALUES (?, ?, ?, ?)",
            [batch, path.name, hashes[path.name], row_count],
        )

    # Commit the completion marker and manifest together with the raw data.
    conn.execute("INSERT INTO raw.loaded_batches VALUES (?)", [batch])


def main() -> None:
    """Read command-line options, load one batch atomically, and print row counts.

    Takes no Python arguments. The CLI accepts a batch number (int, 1 or 2)
    and an optional --database path (pathlib.Path).

    Returns:
        None. Row counts are printed to standard output.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", type=int, choices=[1, 2], help="1 for the initial load, 2 for changes")
    parser.add_argument(
        "--database", type=Path, default=ROOT / "warehouse.duckdb",
        help="DuckDB file (default: warehouse.duckdb in the project root)",
    )
    args = parser.parse_args()

    with duckdb.connect(str(args.database)) as conn:
        # Closing without a commit rolls back the entire load on failure.
        conn.execute("BEGIN TRANSACTION")
        load_batch(conn, args.batch)
        conn.execute("COMMIT")

        # Report cumulative table sizes without printing customer details.
        for table in ("cdc_orders", "cdc_payments", "customers", "finance_daily_revenue"):
            count = conn.execute(f"SELECT count(*) FROM raw.{table}").fetchone()[0]
            print(f"raw.{table}: {count} rows")


if __name__ == "__main__":
    main()
