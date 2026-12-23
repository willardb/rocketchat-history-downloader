"""Tests for export_history.py.

The real rocketchat_API client runs against FakeServer, so only the HTTP layer is fake.

Run with: pipenv run pytest
"""

import datetime
import gzip
import json
import logging
import os
import pickle
from urllib.parse import parse_qsl, urlsplit

import pytest
import requests
from rocketchat_API.rocketchat import RocketChat

import export_history as eh

NOW = datetime.datetime(2024, 3, 10, 15, 0, 0)
LIST_KEYS = {"channels.list.joined": "channels", "dm.list": "ims", "groups.list": "groups"}


def make_response(status, body):
    response = requests.Response()
    response.status_code = status
    response._content = (body if isinstance(body, str) else json.dumps(body)).encode()
    return response


def make_message(message_id, ts):
    return {"_id": message_id, "ts": ts, "msg": f"text {message_id}"}


class FakeServer:
    """In-memory Rocket.Chat server that acts as a requests session."""

    def __init__(self):
        self.rooms = {"channels": [], "ims": [], "groups": []}
        self.messages = {}
        self.max_page = 1000
        self.failures = []
        self.broken_rooms = {}
        self.ignore_offset = False
        self.login_status = 200
        self.calls = []

    def add_room(self, room_id, name=None, kind="channels", messages=(), **fields):
        room = {"_id": room_id, "ts": "2024-01-01T08:00:00.000Z", **fields}
        if name:
            room["name"] = name
        if messages:
            room.setdefault("lm", max(m["ts"] for m in messages))
        self.rooms[kind].append(room)
        self.messages[room_id] = list(messages)

    def history_calls(self):
        return [params for method, params in self.calls if method.endswith(".history")]

    def post(self, url, **kwargs):
        if self.login_status != 200:
            return make_response(self.login_status, {"status": "error"})
        data = {"authToken": "t", "userId": "u"}
        return make_response(200, {"status": "success", "data": data})

    def get(self, url, **kwargs):
        parts = urlsplit(url)
        method = parts.path.rsplit("/", 1)[-1]
        params = dict(parse_qsl(parts.query))
        self.calls.append((method, params))
        if self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, Exception):
                raise failure
            return failure
        if method == "me":
            return make_response(200, {"success": True, "username": "me"})
        if method in LIST_KEYS:
            key = LIST_KEYS[method]
            return make_response(200, {"success": True, key: self._page(self.rooms[key], params)})
        room_id = params["roomId"]
        if room_id in self.broken_rooms:
            return self.broken_rooms[room_id]
        found = [
            m for m in self.messages[room_id] if params["oldest"] <= m["ts"] <= params["latest"]
        ]
        found.sort(key=lambda m: m["ts"], reverse=True)
        return make_response(200, {"success": True, "messages": self._page(found, params)})

    def _page(self, items, params):
        offset = 0 if self.ignore_offset else int(params["offset"])
        return items[offset : offset + min(int(params["count"]), self.max_page)]


@pytest.fixture
def server():
    return FakeServer()


@pytest.fixture
def sleeps(monkeypatch):
    calls = []
    monkeypatch.setattr(eh, "sleep", calls.append)
    return calls


@pytest.fixture
def app(tmp_path, monkeypatch, server, sleeps):
    """Return a function that runs main() in tmp_path against the fake server."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(eh, "utc_now", lambda: NOW)
    monkeypatch.setattr(eh, "RocketChat", lambda **kw: RocketChat(session=server, **kw))
    write_config(tmp_path)
    return lambda *args: eh.main([*args, "settings.cfg"])


def write_config(path, api="user_id = u\nauth_token = t\n", extra=""):
    (path / "settings.cfg").write_text(
        "[files]\nhistory_output_dir = out\nhistory_statefile = state.json\n"
        f"[rc-api]\nserver = http://chat.test/\npause_seconds = 1\n{api}{extra}"
    )


def read_jsonl_gz(path):
    """Read all message objects from a gzipped JSON Lines file."""
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def exported(tmp_path):
    """Map each exported filename to its message IDs."""
    return {
        p.name: [m["_id"] for m in read_jsonl_gz(p)]
        for p in (tmp_path / "out").glob("*-*.jsonl.gz")
    }


def saved_state(tmp_path):
    return json.loads((tmp_path / "state.json").read_text())


# Export behavior


def test_exports_one_file_per_day(app, server, tmp_path):
    server.add_room(
        "R1",
        "general",
        messages=[
            make_message("a", "2024-01-02T00:00:00.000Z"),
            make_message("b", "2024-01-02T23:59:59.999Z"),
            make_message("c", "2024-01-05T12:00:00.000Z"),
        ],
    )
    assert app() == 0
    assert exported(tmp_path) == {
        "2024-01-02-general-R1.jsonl.gz": ["b", "a"],
        "2024-01-05-general-R1.jsonl.gz": ["c"],
    }
    raw = gzip.decompress((tmp_path / "out" / "2024-01-02-general-R1.jsonl.gz").read_bytes())
    lines = raw.decode("utf-8").splitlines()
    assert raw.endswith(b"\n")
    assert [json.loads(line)["_id"] for line in lines] == ["b", "a"]


def test_jsonl_gz_preserves_utf8_and_fields(app, server, tmp_path):
    message = {
        "_id": "u1",
        "ts": "2024-01-02T10:00:00.000Z",
        "msg": "caf\u00e9 \U0001f680\nsecond line",
        "reactions": {":+1:": {"usernames": ["alice"]}},
    }
    server.add_room("R1", "general", messages=[message])
    assert app() == 0
    path = tmp_path / "out" / "2024-01-02-general-R1.jsonl.gz"
    raw_text = gzip.decompress(path.read_bytes()).decode("utf-8")
    assert "caf\u00e9 \U0001f680" in raw_text
    assert read_jsonl_gz(path) == [message]


def test_all_room_types_are_exported(app, server, tmp_path):
    message = [make_message("a", "2024-01-02T10:00:00.000Z")]
    server.add_room("C", "chan", messages=message)
    server.add_room("G", "priv", kind="groups", messages=message)
    server.add_room("D", kind="ims", messages=message, usernames=["me", "alice"])
    assert app() == 0
    assert set(exported(tmp_path)) == {
        "2024-01-02-chan-C.jsonl.gz",
        "2024-01-02-priv-G.jsonl.gz",
        "2024-01-02-direct-alice-D.jsonl.gz",
    }


@pytest.mark.parametrize("max_page", [1000, 7])
def test_busy_day_is_complete_even_when_server_caps_pages(app, server, tmp_path, max_page):
    server.max_page = max_page
    messages = [make_message(f"m{i}", f"2024-01-02T10:00:00.{i:03}Z") for i in range(250)]
    server.add_room("R1", "general", messages=messages)
    assert app() == 0
    ids = exported(tmp_path)["2024-01-02-general-R1.jsonl.gz"]
    assert len(ids) == len(set(ids)) == 250


def test_room_list_is_complete_when_server_caps_pages(app, server, tmp_path):
    server.max_page = 2
    for i in range(5):
        messages = [make_message("a", "2024-01-02T10:00:00.000Z")]
        server.add_room(f"R{i}", f"room{i}", messages=messages)
    assert app() == 0
    assert len(exported(tmp_path)) == 5


def test_server_that_ignores_offset_fails_instead_of_looping(app, server, tmp_path):
    server.add_room("R1", "general", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    server.ignore_offset = True
    assert app() == 1
    assert exported(tmp_path) == {}


def test_quiet_room_needs_few_requests(app, server):
    server.add_room(
        "R1",
        "quiet",
        ts="2022-01-01T00:00:00.000Z",
        messages=[make_message("a", "2024-01-01T12:00:00.000Z")],
    )
    assert app() == 0
    assert len(server.history_calls()) < 12


def test_window_shrinks_for_busy_rooms(app, server, tmp_path):
    write_config(tmp_path, extra="page_size = 1\n")
    messages = [
        make_message(f"{day}-{i}", f"2024-01-{day:02}T10:00:00.{i:03}Z")
        for day in range(1, 29)
        for i in range(10)
    ]
    server.add_room("R1", "busy", messages=messages)
    assert app() == 0
    assert sum(len(ids) for ids in exported(tmp_path).values()) == 280
    last = server.history_calls()[-1]
    assert last["oldest"][:10] > "2024-01-20"


def test_room_without_messages_makes_no_history_request(app, server):
    server.add_room("R1", "empty")
    assert app() == 0
    assert server.history_calls() == []


def test_same_name_rooms_do_not_overwrite_each_other(app, server, tmp_path):
    server.add_room("R1", "same", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    server.add_room(
        "R2", "same", kind="groups", messages=[make_message("b", "2024-01-02T10:00:00.000Z")]
    )
    assert app() == 0
    assert len(exported(tmp_path)) == 2


@pytest.mark.parametrize(
    ("name", "expected"),
    [("a/b", "a_b"), ("..", "room"), ('x:y*"z', "x_y__z"), ("caf\u00e9", "caf\u00e9")],
)
def test_safe_filename(name, expected):
    assert eh.safe_filename(name) == expected


def test_safe_filename_limits_bytes():
    assert len(eh.safe_filename("\u00e9" * 300).encode()) <= 100


# State


def test_second_run_only_fetches_new_messages(app, server, tmp_path):
    server.add_room("R1", "general", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    assert app() == 0
    first = len(server.history_calls())
    assert app() == 0
    assert len(server.history_calls()) == first

    server.messages["R1"].append(make_message("b", "2024-01-09T10:00:00.000Z"))
    server.rooms["channels"][0]["lm"] = "2024-01-09T10:00:00.000Z"
    assert app() == 0
    assert server.history_calls()[first]["oldest"] == "2024-01-03T00:00:00.000Z"
    assert "2024-01-09-general-R1.jsonl.gz" in exported(tmp_path)


def test_unfinished_day_is_exported_again(app, server, tmp_path):
    server.add_room("R1", "general", messages=[make_message("a", "2024-03-10T01:00:00.000Z")])
    assert app("-e", "2024-03-10") == 0
    assert saved_state(tmp_path)["R1"]["lastsaved"].startswith("2024-03-09T23:59:59")

    server.messages["R1"].append(make_message("b", "2024-03-10T14:00:00.000Z"))
    server.rooms["channels"][0]["lm"] = "2024-03-10T14:00:00.000Z"
    assert app("-e", "2024-03-10") == 0
    assert exported(tmp_path)["2024-03-10-general-R1.jsonl.gz"] == ["b", "a"]


def test_default_end_excludes_the_current_utc_day(app, server, tmp_path):
    server.add_room("R1", "general", messages=[make_message("a", "2024-03-10T01:00:00.000Z")])
    assert app() == 0
    assert exported(tmp_path) == {}


def test_start_date_does_not_change_progress(app, server, tmp_path):
    server.add_room(
        "R1",
        "general",
        messages=[
            make_message("a", "2024-01-02T10:00:00.000Z"),
            make_message("b", "2024-01-20T10:00:00.000Z"),
        ],
    )
    assert app("-s", "2024-01-15") == 0
    assert set(exported(tmp_path)) == {"2024-01-20-general-R1.jsonl.gz"}
    assert app() == 0
    assert "2024-01-02-general-R1.jsonl.gz" in exported(tmp_path)

    before = saved_state(tmp_path)["R1"]["lastsaved"]
    assert app("-s", "2024-01-01", "-e", "2024-01-03") == 0
    assert saved_state(tmp_path)["R1"]["lastsaved"] == before


def test_readonly_does_not_write_state(app, server, tmp_path):
    server.add_room("R1", "general", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    assert app("-r") == 0
    assert exported(tmp_path)
    assert not (tmp_path / "state.json").exists()


def test_renamed_room_uses_new_name(app, server, tmp_path):
    server.add_room("R1", "old", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    assert app() == 0
    server.rooms["channels"][0].update(name="new", lm="2024-01-03T10:00:00.000Z")
    server.messages["R1"].append(make_message("b", "2024-01-03T10:00:00.000Z"))
    assert app() == 0
    assert "2024-01-03-new-R1.jsonl.gz" in exported(tmp_path)


def test_room_that_left_the_list_is_skipped(app, server):
    server.add_room("R1", "gone", messages=[make_message("a", "2024-03-10T01:00:00.000Z")])
    assert app() == 0
    server.rooms["channels"].clear()
    server.calls.clear()
    assert app("-e", "2024-03-10") == 0
    assert server.history_calls() == []


def test_resume_from_mid_day_exports_the_whole_day():
    room = {
        "begintime": datetime.datetime(2024, 1, 1),
        "lastsaved": datetime.datetime(2024, 1, 5, 12),
    }
    assert eh.calculate_start_time(room, None) == datetime.datetime(2024, 1, 5)


def legacy_room(**fields):
    return {
        "name": "general",
        "type": "channels",
        "lastsaved": datetime.datetime(2024, 1, 5, 23, 59, 59, 999999),
        "begintime": datetime.datetime(2024, 1, 1),
        "lastmessage": datetime.datetime(2024, 1, 5, 12),
        **fields,
    }


def test_pickle_state_is_migrated_with_backup(app, server, tmp_path):
    legacy = pickle.dumps({"_meta": {"schema_version": 1.1}, "R1": legacy_room()})
    (tmp_path / "state.json").write_bytes(legacy)
    server.add_room(
        "R1",
        "general",
        messages=[
            make_message("a", "2024-01-02T10:00:00.000Z"),
            make_message("b", "2024-01-08T10:00:00.000Z"),
        ],
    )
    assert app() == 0
    assert set(exported(tmp_path)) == {"2024-01-08-general-R1.jsonl.gz"}
    assert saved_state(tmp_path)["_meta"]["schema_version"] == eh.STATE_VERSION
    assert (tmp_path / "state.json.bak").read_bytes() == legacy


def test_state_file_path_is_not_relative_to_output_dir(app, server, tmp_path):
    server.add_room("R1", "general", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    assert app() == 0
    assert (tmp_path / "state.json").is_file()
    assert not (tmp_path / "out" / "state.json").exists()


def test_version_1_0_room_types_are_upgraded(tmp_path):
    path = tmp_path / "state.pkl"
    rooms = {"C": legacy_room(type="channel"), "D": legacy_room(type="direct")}
    path.write_bytes(pickle.dumps(rooms))
    state = eh.StateManager(str(path), logging.getLogger("test")).load()
    assert (state["C"]["type"], state["D"]["type"]) == ("channels", "ims")


@pytest.mark.parametrize(
    "content",
    [
        b"garbage",
        b"[]",
        b'{"_meta": {"schema_version": 99}}',
        b'{"_meta": {"schema_version": 1.2}, "R1": {}}',
        pickle.dumps(os.system),
    ],
)
def test_unusable_state_is_rejected_and_kept(app, tmp_path, content):
    state_file = tmp_path / "state.json"
    state_file.write_bytes(content)
    assert app() == 1
    assert state_file.read_bytes() == content


def test_failed_write_keeps_the_old_file(tmp_path, monkeypatch):
    path = tmp_path / "file"
    path.write_text("old")

    def fail(*args):
        raise OSError("disk error")

    monkeypatch.setattr(eh.os, "replace", fail)
    with pytest.raises(OSError):
        eh.write_atomic(str(path), b"new")
    assert path.read_text() == "old"


# Errors and retries

RATE_LIMIT = {
    "success": False,
    "error": "Error, too many requests. You must wait 7 seconds [error-too-many-requests]",
}


@pytest.mark.parametrize(
    ("failure", "delay"),
    [
        (make_response(429, RATE_LIMIT), 7),
        (make_response(400, RATE_LIMIT), 7),
        (make_response(200, RATE_LIMIT), 7),
        (make_response(429, "slow down"), 2),
        (make_response(502, "bad gateway"), 2),
        (make_response(200, "<html>not json</html>"), 2),
        (requests.exceptions.ReadTimeout("slow"), 2),
        (requests.exceptions.ConnectionError("reset"), 2),
    ],
)
def test_temporary_failures_are_retried(app, server, sleeps, tmp_path, failure, delay):
    server.add_room("R1", "general", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    server.failures = [failure]
    assert app() == 0
    assert sleeps[0] == delay
    assert len(exported(tmp_path)) == 1


def test_retries_stop_after_the_limit(app, server, sleeps):
    server.failures = [requests.exceptions.ReadTimeout("slow")] * 20
    assert app() == 1
    assert len(server.calls) == eh.MAX_RETRIES
    assert sleeps == [2, 4, 8, 16]


def test_long_rate_limit_is_not_waited_for(app, server, sleeps):
    error = "You must wait 9999 seconds [error-too-many-requests]"
    server.failures = [make_response(429, {"success": False, "error": error})]
    assert app() == 1
    assert sleeps == []


def test_one_broken_room_does_not_stop_the_others(app, server, tmp_path, capsys):
    message = [make_message("a", "2024-01-02T10:00:00.000Z")]
    server.add_room("BAD", "bad", messages=message)
    server.add_room("OK", "good", messages=message)
    server.broken_rooms["BAD"] = make_response(
        400, {"success": False, "error": "error-room-not-found"}
    )
    assert app() == 1
    assert set(exported(tmp_path)) == {"2024-01-02-good-OK.jsonl.gz"}
    assert saved_state(tmp_path)["BAD"]["lastsaved"] == eh.NULL_DATE.isoformat()
    assert "1 of 2 rooms failed" in capsys.readouterr().err


def test_expired_login_stops_the_run(app, server):
    message = [make_message("a", "2024-01-02T10:00:00.000Z")]
    denied = make_response(401, {"success": False, "error": "You must be logged in"})
    for room_id in ("R1", "R2"):
        server.add_room(room_id, room_id, messages=message)
        server.broken_rooms[room_id] = denied
    assert app() == 1
    assert len(server.history_calls()) == 1


def test_password_login(app, server, tmp_path):
    write_config(tmp_path, api="user = me\npass = secret\n")
    assert app() == 0
    server.login_status = 401
    assert app() == 1
    server.login_status = 500
    assert app() == 1


def test_interrupt_returns_130(app, server, monkeypatch):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(server, "get", interrupt)
    assert app() == 130


# Command line and config


def test_room_and_exclude_filters(app, server, tmp_path):
    for room_id, name in (("1", "team-a"), ("2", "team-b"), ("3", "other")):
        messages = [make_message("a", "2024-01-02T10:00:00.000Z")]
        server.add_room(room_id, name, messages=messages)
    assert app("--room", "team-*", "--room", "3", "--exclude", "team-b") == 0
    assert set(exported(tmp_path)) == {
        "2024-01-02-team-a-1.jsonl.gz",
        "2024-01-02-other-3.jsonl.gz",
    }


def test_room_filter_without_match_fails(app, server, capsys):
    server.add_room("1", "general")
    assert app("--room", "typo") == 1
    assert "typo" in capsys.readouterr().err


@pytest.mark.parametrize("option", ["--list-rooms", "--dry-run"])
def test_preview_options_write_nothing(app, server, tmp_path, capsys, option):
    server.add_room("R1", "general", messages=[make_message("a", "2024-01-02T10:00:00.000Z")])
    server.add_room("R2", "empty")
    assert app(option) == 0
    output = capsys.readouterr().out
    assert "general" in output and "R1" in output and "empty" in output
    assert not (tmp_path / "out").exists()
    assert server.history_calls() == []


@pytest.mark.parametrize(
    "args", [["-s", "01/02/2024"], ["-e", "nope"], ["-s", "2024-02-01", "-e", "2024-01-01"]]
)
def test_bad_dates_are_usage_errors(app, args, capsys):
    with pytest.raises(SystemExit) as error:
        app(*args)
    assert error.value.code == 2
    assert "Traceback" not in capsys.readouterr().err


def test_missing_config_file(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert eh.main(["nope.cfg"]) == 1
    assert "nope.cfg" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        ("[files]\n", "history_output_dir"),
        ("not a config", "Cannot read"),
        ("[files]\nhistory_output_dir = o\nhistory_statefile = s\n", "server"),
    ],
)
def test_incomplete_config(tmp_path, content, expected):
    path = tmp_path / "bad.cfg"
    path.write_text(content)
    with pytest.raises(eh.ExportError, match=expected):
        eh.Config(str(path))


@pytest.mark.parametrize("extra", ["page_size = 0\n", "page_size = many\n"])
def test_bad_page_size(tmp_path, extra):
    write_config(tmp_path, extra=extra)
    with pytest.raises(eh.ExportError, match="page_size"):
        eh.Config(str(tmp_path / "settings.cfg"))


def test_missing_credentials(app, tmp_path, capsys):
    write_config(tmp_path, api="user_id =\nauth_token =\n")
    assert app() == 1
    assert "credentials" in capsys.readouterr().err


def test_old_config_key_is_accepted_with_warning(app, tmp_path, capsys):
    write_config(tmp_path, extra="max_msg_count_per_day = 99999\n")
    assert app() == 0
    assert "max_msg_count_per_day" in capsys.readouterr().err


def test_timestamp_has_milliseconds():
    value = datetime.datetime(2024, 1, 15, 10, 30, 45, 123456)
    assert eh.get_rocketchat_timestamp(value) == "2024-01-15T10:30:45.123Z"
