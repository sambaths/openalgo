"""The market timing override table reaches existing installs.

New installs get ``market_timing_overrides`` from ``init_db()``, and the app
creates any missing table on every start, so ``upgrade/migrate_market_timing_
overrides.py`` only matters for an install that runs ``migrate_all.py`` first.
Tested against a populated database holding other tables and rows: creating
the table must leave them alone, run twice without error, and report through
``--status``.
"""

import os
import sqlite3
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "upgrade" / "migrate_market_timing_overrides.py"

OTHER_TABLES = """
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    username VARCHAR(80) UNIQUE NOT NULL
);
CREATE TABLE market_timings (
    id INTEGER PRIMARY KEY,
    exchange_code VARCHAR(10) NOT NULL UNIQUE,
    start_time VARCHAR(5) NOT NULL,
    end_time VARCHAR(5) NOT NULL,
    start_offset BIGINT NOT NULL,
    end_offset BIGINT NOT NULL
);
INSERT INTO users VALUES (1, 'trader');
INSERT INTO market_timings VALUES (1, 'NSE', '09:15', '15:30', 33300000, 55800000);
"""


def _run(db_url, *args):
    env = dict(os.environ)
    env["DATABASE_URL"] = db_url
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
    )


def _query(path: Path, sql: str) -> list[tuple]:
    conn = sqlite3.connect(path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def _columns(path: Path, table: str) -> list[str]:
    return [row[1] for row in _query(path, f"PRAGMA table_info({table})")]


def test_the_script_creates_the_table_on_a_populated_database_and_is_idempotent(tmp_path):
    db = tmp_path / "openalgo.db"
    conn = sqlite3.connect(db)
    conn.executescript(OTHER_TABLES)
    conn.commit()
    conn.close()
    url = f"sqlite:///{db.as_posix()}"

    before = _run(url, "--status")
    assert before.returncode == 0, before.stderr
    assert "market_timing_overrides" in before.stdout and "missing" in before.stdout

    first = _run(url)
    assert first.returncode == 0, first.stderr
    assert "[OK] Created market_timing_overrides" in first.stdout
    assert _columns(db, "market_timing_overrides") == [
        "id",
        "exchange_code",
        "timing_date",
        "start_time",
        "end_time",
        "start_offset",
        "end_offset",
    ]
    assert _query(db, "SELECT username FROM users") == [("trader",)]
    assert _query(db, "SELECT exchange_code, end_offset FROM market_timings") == [("NSE", 55800000)]

    again = _run(url)
    assert again.returncode == 0, again.stderr
    assert "[SKIP]" in again.stdout

    after = _run(url, "--status")
    assert after.returncode == 0, after.stderr
    assert "present" in after.stdout and "Nothing to change" in after.stdout


def test_a_missing_database_file_is_left_for_the_app(tmp_path):
    db = tmp_path / "openalgo.db"

    result = _run(f"sqlite:///{db.as_posix()}")

    assert result.returncode == 0, result.stderr
    assert "No database yet" in result.stdout
    assert not db.exists()


def test_the_script_is_registered_with_migrate_all():
    sys.path.insert(0, str(ROOT / "upgrade"))
    try:
        import migrate_all
    finally:
        sys.path.pop(0)

    names = [name for name, _label in migrate_all.MIGRATIONS]
    assert "migrate_market_timing_overrides.py" in names
