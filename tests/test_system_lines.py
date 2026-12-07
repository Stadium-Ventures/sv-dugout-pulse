"""System lines go to #sv-automation, never to #dugout-pulse.

Two posts are about the system, not about a client's game: the overnight
backfill note and the stuck-client ping (Tom, 2026-12-07). Both must go out
through scripts/_automation_notify.post_automation and must never touch the
product-channel sender, src.alerts.send_slack_message.

All names here are invented.
"""
import json
import os

import pytest

# main.py imports the full pipeline; give it harmless env so import never
# depends on repo secrets.
os.environ.setdefault("ROSTER_URL", "http://example.invalid/roster.csv")

import main  # noqa: E402
import scripts._automation_notify as automation  # noqa: E402
import src.alerts as alerts  # noqa: E402


@pytest.fixture
def channels(monkeypatch):
    """Record what would go to each channel; nothing reaches Slack or disk."""
    sent = {"automation": [], "product": [], "saved": 0}

    def fake_automation(text, blocks=None):
        sent["automation"].append(text)
        return True

    def fake_product(text, blocks=None):
        sent["product"].append(text)
        return True

    def fake_save():
        sent["saved"] += 1

    monkeypatch.setattr(automation, "post_automation", fake_automation)
    monkeypatch.setattr(alerts, "send_slack_message", fake_product)
    monkeypatch.setattr(alerts, "save_sent_alerts", fake_save)
    monkeypatch.setattr(alerts, "_sent_alerts", {})
    return sent


def _capture_states(rescued: int, already: int = 2, still_missing: int = 1):
    """Before/after snapshots in the shape _read_yesterday_capture_state returns."""
    pre, post = {}, {}
    for i in range(rescued):
        key = (f"Rescued Player{i}", 0)
        pre[key] = {"captured": False, "team": "Test State"}
        post[key] = {"captured": True, "team": "Test State"}
    for i in range(already):
        key = (f"Fine Player{i}", 0)
        pre[key] = {"captured": True, "team": "Sample Tech"}
        post[key] = {"captured": True, "team": "Sample Tech"}
    for i in range(still_missing):
        key = (f"Missing Player{i}", 0)
        pre[key] = {"captured": False, "team": "Example College"}
        post[key] = {"captured": False, "team": "Example College"}
    return pre, post


# ---------------------------------------------------------------------------
# Overnight backfill note
# ---------------------------------------------------------------------------

def test_backfill_with_nothing_rescued_is_silent(channels):
    main._slack_backfill_summary(*_capture_states(rescued=0))
    assert channels["automation"] == []
    assert channels["product"] == []


def test_backfill_with_a_few_rescues_is_silent(channels):
    # A handful of rescued games is the backfill working, not a problem.
    pre, post = _capture_states(rescued=main._BACKFILL_NOTE_MIN_RESCUED - 1)
    main._slack_backfill_summary(pre, post)
    assert channels["automation"] == []
    assert channels["product"] == []


def test_backfill_with_many_rescues_posts_to_automation_only(channels):
    pre, post = _capture_states(rescued=main._BACKFILL_NOTE_MIN_RESCUED + 2)
    main._slack_backfill_summary(pre, post)

    assert channels["product"] == []
    assert len(channels["automation"]) == 1
    text = channels["automation"][0]
    assert text.startswith("*Live stats missed 7 client games yesterday.")
    assert "\nHow we know: " in text
    assert "\nWhat to do: " in text
    assert "Rescued Player0 (Test State)" in text
    assert text.count("Rescued Player") == 5  # first five named...
    assert "and 2 more" in text               # ...the rest counted
    assert "Fine Player" not in text and "Missing Player" not in text
    assert "—" not in text


def test_backfill_counts_a_game_that_first_shows_up_after_the_retry(channels):
    pre, post = _capture_states(rescued=main._BACKFILL_NOTE_MIN_RESCUED - 1)
    post[("Late Arrival", 0)] = {"captured": True, "team": "Test State"}
    main._slack_backfill_summary(pre, post)
    assert len(channels["automation"]) == 1
    assert channels["product"] == []


def test_backfill_note_failure_never_crashes_the_run(channels, monkeypatch):
    def boom(text, blocks=None):
        raise RuntimeError("slack is down")

    monkeypatch.setattr(automation, "post_automation", boom)
    pre, post = _capture_states(rescued=main._BACKFILL_NOTE_MIN_RESCUED)
    main._slack_backfill_summary(pre, post)  # must not raise
    assert channels["product"] == []


# ---------------------------------------------------------------------------
# Stuck-client ping
# ---------------------------------------------------------------------------

def _player(name, captured, tier=1, team="Test State", sources=("d1baseball", "espn")):
    return {
        "name": name,
        "team": team,
        "tier": tier,
        "captured": captured,
        "sources_tried": list(sources),
    }


@pytest.fixture
def history_file(monkeypatch, tmp_path):
    path = tmp_path / "player_health_history.json"
    monkeypatch.setattr(main, "PLAYER_HEALTH_HISTORY_PATH", str(path))

    def write(history):
        path.write_text(json.dumps(history))

    return write


def test_stuck_client_posts_to_automation_only(channels, history_file):
    history_file([
        {"date": "2026-04-01", "players": [_player("Sam Example", True)]},
        {"date": "2026-04-02", "players": [_player("Sam Example", False)]},
        {"date": "2026-04-03", "players": [_player("Sam Example", False)]},
        {"date": "2026-04-04", "players": [_player("Sam Example", False)]},
    ])
    main._check_stuck_clients()

    assert channels["product"] == []
    assert len(channels["automation"]) == 1
    text = channels["automation"][0]
    assert text.startswith(
        "*Live stats have come up empty for Sam Example (Test State) on his last 3 game days.*"
    )
    assert "\nHow we know: he had games on 3 of the last 3 days we checked" in text
    assert "The last day we got his stats was 2026-04-01." in text
    assert "Places we tried: d1baseball, espn." in text
    assert "\nWhat to do: " in text
    assert "—" not in text
    assert channels["saved"] == 1


def test_stuck_client_with_no_earlier_capture_says_so_plainly(channels, history_file):
    history_file([
        {"date": "2026-04-02", "players": [_player("Pat Sample", False, sources=())]},
        {"date": "2026-04-03", "players": []},
        {"date": "2026-04-04", "players": [_player("Pat Sample", False, sources=())]},
    ])
    main._check_stuck_clients()

    assert len(channels["automation"]) == 1
    text = channels["automation"][0]
    assert "on his last 2 game days" in text
    assert "he had games on 2 of the last 3 days we checked" in text
    assert "We have no earlier day on file where we got his stats." in text
    assert "Places we tried" not in text
    assert "—" not in text


def test_stuck_ping_is_once_a_day_and_only_marked_when_delivered(
        channels, history_file, monkeypatch):
    history_file([
        {"date": "2026-04-03", "players": [_player("Sam Example", False)]},
        {"date": "2026-04-04", "players": [_player("Sam Example", False)]},
    ])

    # Not delivered (e.g. webhook unset): nothing is marked, so it tries again.
    monkeypatch.setattr(automation, "post_automation", lambda text, blocks=None: False)
    main._check_stuck_clients()
    assert channels["saved"] == 0

    delivered = []
    monkeypatch.setattr(
        automation, "post_automation",
        lambda text, blocks=None: delivered.append(text) or True,
    )
    main._check_stuck_clients()
    main._check_stuck_clients()  # second pass the same day stays quiet
    assert len(delivered) == 1
    assert channels["product"] == []


def test_recruits_recovered_and_one_off_misses_are_not_pinged(channels, history_file):
    history_file([
        {"date": "2026-04-02", "players": [
            _player("Recruit Example", False, tier=99),
            _player("Back Again", False),
        ]},
        {"date": "2026-04-03", "players": [
            _player("Recruit Example", False, tier=99),
            _player("Back Again", True),
        ]},
        {"date": "2026-04-04", "players": [
            _player("Recruit Example", False, tier=99),
            _player("One Miss", False),
        ]},
    ])
    main._check_stuck_clients()
    assert channels["automation"] == []
    assert channels["product"] == []
