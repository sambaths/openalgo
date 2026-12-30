"""Market timings can be scheduled ahead of the date they apply to (#2566).

An admin records an exchange's session hours for a future date. The override
replaces that exchange's regular hours on its own date only: the day before
and the day after keep the default timings, a weekend stays closed, and a
special session or holiday row for the date keeps precedence.
"""

import inspect
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest
from flask import Flask
from sqlalchemy.orm import scoped_session, sessionmaker

import database.market_calendar_db as mc
from blueprints import admin
from database.engine_factory import create_db_engine

INDIA = ZoneInfo("Asia/Kolkata")
SCHEDULED = date(2040, 1, 3)  # a Tuesday
NEXT_DAY = date(2040, 1, 4)  # a Wednesday
SATURDAY = date(2040, 1, 7)


@pytest.fixture
def calendar(tmp_path, monkeypatch):
    """The calendar on its own tables, seeded with no overrides."""
    engine = create_db_engine(f"sqlite:///{(tmp_path / 'calendar.db').as_posix()}")
    session = scoped_session(sessionmaker(autocommit=False, autoflush=False, bind=engine))
    monkeypatch.setattr(mc, "engine", engine)
    monkeypatch.setattr(mc, "db_session", session)
    # Swapped by hand: monkeypatch reads the old value with getattr, and a
    # query property read on the declarative base itself raises.
    previous_query = mc.Base.__dict__["query"]
    mc.Base.query = session.query_property()
    try:
        mc.Base.metadata.create_all(engine)
        mc.clear_market_calendar_cache()
        yield mc
    finally:
        mc.clear_market_calendar_cache()
        mc.Base.query = previous_query
        session.remove()
        engine.dispose()


def india_ms(day: date, hour: int, minute: int) -> int:
    return int(
        datetime(day.year, day.month, day.day, hour, minute, tzinfo=INDIA).timestamp() * 1000
    )


def by_exchange(rows: list[dict]) -> dict[str, tuple[int, int]]:
    return {row["exchange"]: (row["start_time"], row["end_time"]) for row in rows}


def test_a_scheduled_timing_replaces_the_hours_on_its_date_only(calendar):
    assert calendar.upsert_timing_override("NSE", SCHEDULED, "09:15", "15:45") is True

    day = by_exchange(calendar.get_market_timings_for_date(SCHEDULED))
    assert day["NSE"] == (india_ms(SCHEDULED, 9, 15), india_ms(SCHEDULED, 15, 45))
    assert day["BSE"] == (india_ms(SCHEDULED, 9, 15), india_ms(SCHEDULED, 15, 30))

    next_day = by_exchange(calendar.get_market_timings_for_date(NEXT_DAY))
    assert next_day["NSE"] == (india_ms(NEXT_DAY, 9, 15), india_ms(NEXT_DAY, 15, 30))


def test_the_session_window_uses_the_scheduled_timing(calendar):
    calendar.upsert_timing_override("NSE", SCHEDULED, "09:30", "15:45")

    assert calendar.get_effective_session_window(SCHEDULED, "NSE") == {
        "start_ms": india_ms(SCHEDULED, 9, 30),
        "end_ms": india_ms(SCHEDULED, 15, 45),
        "is_special": False,
    }
    assert calendar.get_effective_session_window(NEXT_DAY, "NSE") == {
        "start_ms": india_ms(NEXT_DAY, 9, 15),
        "end_ms": india_ms(NEXT_DAY, 15, 30),
        "is_special": False,
    }


def test_a_scheduled_timing_does_not_open_a_weekend(calendar):
    calendar.upsert_timing_override("NSE", SATURDAY, "09:15", "15:45")

    assert "NSE" not in by_exchange(calendar.get_market_timings_for_date(SATURDAY))
    assert calendar.get_effective_session_window(SATURDAY, "NSE") is None


def test_a_special_session_on_the_date_keeps_its_own_hours(calendar):
    holiday = calendar.Holiday(
        holiday_date=SCHEDULED,
        description="Special session",
        holiday_type="SPECIAL_SESSION",
        year=SCHEDULED.year,
    )
    calendar.db_session.add(holiday)
    calendar.db_session.flush()
    calendar.db_session.add(
        calendar.HolidayExchange(
            holiday_id=holiday.id,
            exchange_code="NSE",
            is_open=True,
            start_time=india_ms(SCHEDULED, 10, 0),
            end_time=india_ms(SCHEDULED, 11, 0),
        )
    )
    calendar.db_session.commit()
    calendar.clear_market_calendar_cache()

    calendar.upsert_timing_override("NSE", SCHEDULED, "09:15", "15:45")

    day = by_exchange(calendar.get_market_timings_for_date(SCHEDULED))
    assert day["NSE"] == (india_ms(SCHEDULED, 10, 0), india_ms(SCHEDULED, 11, 0))
    window = calendar.get_effective_session_window(SCHEDULED, "NSE")
    assert window is not None and window["is_special"] is True


def test_rescheduling_the_same_date_replaces_the_earlier_row(calendar):
    calendar.upsert_timing_override("NSE", SCHEDULED, "09:15", "15:45")
    calendar.upsert_timing_override("NSE", SCHEDULED, "09:00", "14:00")
    calendar.upsert_timing_override("BSE", SCHEDULED, "09:15", "15:40")

    rows = calendar.list_timing_overrides(SCHEDULED)
    assert [(row["exchange"], row["date"], row["start_time"], row["end_time"]) for row in rows] == [
        ("BSE", SCHEDULED.isoformat(), "09:15", "15:40"),
        ("NSE", SCHEDULED.isoformat(), "09:00", "14:00"),
    ]
    day = by_exchange(calendar.get_market_timings_for_date(SCHEDULED))
    assert day["NSE"] == (india_ms(SCHEDULED, 9, 0), india_ms(SCHEDULED, 14, 0))


def test_removing_a_scheduled_timing_restores_the_default_hours(calendar):
    calendar.upsert_timing_override("NSE", SCHEDULED, "09:15", "15:45")

    assert calendar.delete_timing_override("nse", SCHEDULED) is True
    assert calendar.delete_timing_override("NSE", SCHEDULED) is False

    day = by_exchange(calendar.get_market_timings_for_date(SCHEDULED))
    assert day["NSE"] == (india_ms(SCHEDULED, 9, 15), india_ms(SCHEDULED, 15, 30))


def _statused(result):
    """A route's (body, status) tuple as one response with that status."""
    if isinstance(result, tuple):
        response, status = result
        response.status_code = status
        return response
    return result


def _schedule_route(payload):
    with Flask(__name__).test_request_context(json=payload):
        return _statused(inspect.unwrap(admin.api_timings_override_schedule)())


def _delete_route(exchange, day):
    with Flask(__name__).test_request_context():
        return _statused(inspect.unwrap(admin.api_timings_override_delete)(exchange, day))


def test_the_admin_schedule_route_adds_a_change(calendar):
    response = _schedule_route(
        {
            "exchange": "nse",
            "date": SCHEDULED.isoformat(),
            "start_time": "09:15",
            "end_time": "15:45",
        }
    )

    assert response.status_code == 200
    assert response.get_json()["status"] == "success"
    [row] = calendar.list_timing_overrides(SCHEDULED)
    assert (row["exchange"], row["date"], row["start_time"], row["end_time"]) == (
        "NSE",
        SCHEDULED.isoformat(),
        "09:15",
        "15:45",
    )


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({"exchange": "NSE", "date": "2040-01-03", "start_time": "09:15"}, "required"),
        (
            {"exchange": "MOON", "date": "2040-01-03", "start_time": "09:15", "end_time": "15:30"},
            "Exchange must be one of",
        ),
        (
            {
                "exchange": "CRYPTO",
                "date": "2040-01-03",
                "start_time": "09:15",
                "end_time": "15:30",
            },
            "cannot be changed",
        ),
        (
            {"exchange": "NSE", "date": "03-01-2040", "start_time": "09:15", "end_time": "15:30"},
            "Invalid date format",
        ),
        (
            {"exchange": "NSE", "date": "2020-01-01", "start_time": "09:15", "end_time": "15:30"},
            "today or a future date",
        ),
        (
            {"exchange": "NSE", "date": "2040-01-03", "start_time": "9am", "end_time": "15:30"},
            "Invalid time format",
        ),
        (
            {"exchange": "NSE", "date": "2040-01-03", "start_time": "15:30", "end_time": "09:15"},
            "End time must be after",
        ),
        (["NSE"], "JSON object"),
    ],
)
def test_the_admin_schedule_route_refuses_bad_input(calendar, payload, message):
    response = _schedule_route(payload)

    assert response.status_code == 400
    body = response.get_json()
    assert body["status"] == "error"
    assert message in body["message"]
    assert calendar.list_timing_overrides(SCHEDULED) == []


def test_the_admin_timings_list_carries_the_schedule_and_the_date_check_applies_it(calendar):
    _schedule_route(
        {
            "exchange": "NSE",
            "date": SCHEDULED.isoformat(),
            "start_time": "09:15",
            "end_time": "15:45",
        }
    )

    with Flask(__name__).test_request_context():
        listing = inspect.unwrap(admin.api_timings_list)().get_json()
    assert [
        (row["exchange"], row["date"], row["start_time"], row["end_time"])
        for row in listing["overrides"]
    ] == [("NSE", SCHEDULED.isoformat(), "09:15", "15:45")]

    with Flask(__name__).test_request_context(json={"date": SCHEDULED.isoformat()}):
        checked = inspect.unwrap(admin.api_timings_check)().get_json()
    assert [row for row in checked["timings"] if row["exchange"] == "NSE"] == [
        {"exchange": "NSE", "start_time": "09:15", "end_time": "15:45"}
    ]


def test_the_admin_delete_route_removes_a_change_and_reports_when_none_is_scheduled(calendar):
    _schedule_route(
        {
            "exchange": "NSE",
            "date": SCHEDULED.isoformat(),
            "start_time": "09:15",
            "end_time": "15:45",
        }
    )

    removed = _delete_route("nse", SCHEDULED.isoformat())
    assert removed.status_code == 200
    assert removed.get_json()["status"] == "success"
    assert calendar.list_timing_overrides(SCHEDULED) == []

    missing = _delete_route("NSE", SCHEDULED.isoformat())
    assert missing.status_code == 404
    assert "No timing change is scheduled" in missing.get_json()["message"]

    bad_date = _delete_route("NSE", "2040/01/03")
    assert bad_date.status_code == 400
