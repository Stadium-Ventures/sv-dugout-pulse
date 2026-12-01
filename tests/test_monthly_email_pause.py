from datetime import date

from scripts import monthly_email as m


def test_paused_through_february_first():
    assert m.is_paused(date(2026, 12, 1))
    assert m.is_paused(date(2027, 1, 1))
    assert m.is_paused(date(2027, 2, 1))


def test_resumes_march_first():
    assert not m.is_paused(date(2027, 3, 1))
    assert not m.is_paused(date(2027, 4, 1))


def test_dry_run_and_test_sends_bypass_pause():
    assert not m.is_paused(date(2027, 1, 1), dry_run=True)
    assert not m.is_paused(date(2027, 1, 1), to_override=True)


def test_scheduled_send_exits_without_sending(monkeypatch):
    def boom(_today):
        raise AssertionError("build_payload should not run while paused")
    monkeypatch.setattr(m, "build_payload", boom)
    m.main(["--today", "2027-01-01"])
