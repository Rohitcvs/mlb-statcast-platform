"""Versioned schema migrations: apply sql/NNN_*.sql files in order, once each.

    python -m pipeline.load.migrate

Each file runs in its own transaction together with the row that records it in public.schema_migrations,
so a migration is either fully applied and recorded, or not applied at all. The file's SHA-256 is stored
too: editing a migration that already ran is an error (write a new migration instead).
"""

import hashlib
import logging
import re
from pathlib import Path

import psycopg

from pipeline.common import config

log = logging.getLogger("migrate")

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"
MIGRATION_FILE = re.compile(r"^(\d{3})_[a-z0-9_]+\.sql$")
# Any constant works; it just has to be the same for every process that runs migrations.
ADVISORY_LOCK_ID = 2026_0001

TRACKING_TABLE = """
CREATE TABLE IF NOT EXISTS public.schema_migrations (
    version    text PRIMARY KEY,
    filename   text        NOT NULL,
    checksum   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)
"""


def discover(sql_dir: Path = SQL_DIR) -> list[tuple[str, Path]]:
    """Migration files sorted by version. Duplicate version numbers are rejected."""
    found: dict[str, Path] = {}
    for path in sorted(sql_dir.glob("*.sql")):
        match = MIGRATION_FILE.match(path.name)
        if not match:
            continue
        version = match.group(1)
        if version in found:
            raise ValueError(f"Two migrations share version {version}: {found[version].name}, {path.name}")
        found[version] = path
    return sorted(found.items())


def checksum(path: Path) -> str:
    """SHA-256 of the file with line endings normalised, so a CRLF checkout on Windows matches LF on Linux."""
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def migrate(conn: psycopg.Connection, sql_dir: Path = SQL_DIR) -> list[str]:
    """Apply pending migrations; return the versions applied by this call. `conn` must be in autocommit mode."""
    with conn.transaction():
        conn.execute(TRACKING_TABLE)
    applied_now = []
    for version, path in discover(sql_dir):
        with conn.transaction():
            # Serialise concurrent loaders: the second one waits here, then sees the migration as applied.
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (ADVISORY_LOCK_ID,))
            row = conn.execute(
                "SELECT checksum FROM public.schema_migrations WHERE version = %s", (version,)
            ).fetchone()
            if row is not None:
                if row[0] != checksum(path):
                    raise RuntimeError(f"Migration {path.name} changed after it was applied; add a new migration")
                continue
            conn.execute(path.read_text(encoding="utf-8"))
            conn.execute(
                "INSERT INTO public.schema_migrations (version, filename, checksum) VALUES (%s, %s, %s)",
                (version, path.name, checksum(path)),
            )
            applied_now.append(version)
            log.info("Applied migration %s", path.name)
    if not applied_now:
        log.info("Schema is up to date")
    return applied_now


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)


if __name__ == "__main__":
    main()
