#!/usr/bin/env python3
"""Migration: market timing changes scheduled ahead of the date.

Adds the ``market_timing_overrides`` table to the market calendar database:
one row per exchange and date, holding the session hours that replace that
exchange's regular timings on the date only, so an admin can record a known
change before the day arrives.

The app creates the table at startup (``init_db()`` runs ``create_all``), so a
restart is enough for a normal upgrade; this script does the same for an
install that runs ``migrate_all.py`` first. There is nothing to backfill: an
install schedules its own changes.

Idempotent, and safe to re-run.

Usage:
    cd upgrade
    uv run migrate_market_timing_overrides.py
    uv run migrate_market_timing_overrides.py --status
"""

import argparse
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

sys.path.insert(0, PROJECT_ROOT)
# Register the app's SQLite pragmas on this process's engines, so a migration
# waits the same 15s for a write lock the running app does instead of the
# sqlite3 default of 5s (GitHub issue #1726).
import _pragmas  # noqa: F401,E402

TABLE = "market_timing_overrides"


def resolve_sqlite_path(db_url: str) -> str:
    """Make a relative sqlite:/// path absolute against the project root.

    The documented invocation runs from upgrade/, and DATABASE_URL is relative
    by default ("sqlite:///db/openalgo.db"). Left relative it would point at
    upgrade/db/openalgo.db, which SQLAlchemy creates empty on connect, and the
    migration would report success against a database the app never opens.

    Args:
        db_url: The database URL.

    Returns:
        str: The URL with any relative SQLite path made absolute.
    """
    prefix = "sqlite:///"
    if not db_url.startswith(prefix):
        return db_url
    path = db_url[len(prefix) :]
    if not path or path == ":memory:" or os.path.isabs(path):
        return db_url
    return prefix + os.path.join(PROJECT_ROOT, path)


def get_database_url() -> str:
    """The database this instance uses.

    Returns:
        str: The SQLAlchemy URL.
    """
    from dotenv import load_dotenv

    load_dotenv(os.path.join(PROJECT_ROOT, ".env"))
    return resolve_sqlite_path(os.getenv("DATABASE_URL", "sqlite:///db/openalgo.db"))


def sqlite_file(db_url: str) -> str | None:
    """The file a sqlite URL points at, or None for any other backend.

    Args:
        db_url: The database URL.

    Returns:
        str | None: The file path.
    """
    prefix = "sqlite:///"
    if not db_url.startswith(prefix):
        return None
    path = db_url[len(prefix) :]
    return path if path and path != ":memory:" else None


def main() -> int:
    """Entry point.

    Returns:
        int: 0 on success, 1 on failure.
    """
    parser = argparse.ArgumentParser(description="Add the market timing override table")
    parser.add_argument(
        "--status", action="store_true", help="Report what would change without changing it"
    )
    args = parser.parse_args()

    db_url = get_database_url()
    path = sqlite_file(db_url)
    if path is not None and not os.path.exists(path):
        # Connecting would create an empty file; the app creates the table on
        # its first start.
        print("No database yet. The app creates this table on first start.")
        return 0

    # database.market_calendar_db builds its engine from DATABASE_URL at import.
    os.environ["DATABASE_URL"] = db_url
    from sqlalchemy import inspect

    from database import market_calendar_db as calendar

    engine = calendar.engine
    try:
        present = TABLE in set(inspect(engine).get_table_names())
        if args.status:
            print("Market timing overrides")
            print("-" * 62)
            print(f"  {TABLE:<48} {'present' if present else 'missing'}")
            print("Nothing to change." if present else "Would create 1 table.")
            return 0

        print("=" * 62)
        print("Migration: market timing changes scheduled in advance")
        print("=" * 62)
        if present:
            print(f"  [SKIP] {TABLE} already exists")
        else:
            calendar.MarketTimingOverride.__table__.create(bind=engine, checkfirst=True)
            if TABLE not in set(inspect(engine).get_table_names()):
                print(f"  [FAIL] Could not create {TABLE}")
                return 1
            print(f"  [OK] Created {TABLE}")
        print("-" * 62)
        print("Migration complete.")
        return 0
    except Exception as exc:  # noqa: BLE001 - the script reports any failure as its exit code
        print(f"  [FAIL] Could not create {TABLE}: {type(exc).__name__}: {exc}")
        return 1
    finally:
        calendar.db_session.remove()
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
