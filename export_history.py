"""Download raw message history for joined Rocket.Chat channels, groups, and direct messages.

See README.md for setup and usage. All dates and day boundaries are in UTC.

Author: Ben Willard <willardb@gmail.com> (https://github.com/willardb)
"""

from __future__ import annotations

import argparse
import configparser
import datetime
import fnmatch
import gzip
import io
import json
import logging
import os
import pickle
import re
import shutil
import sys
from time import sleep
from typing import Any

import requests
from rocketchat_API.APIExceptions.RocketExceptions import (
    RocketApiException,
    RocketAuthenticationException,
    RocketBadStatusCodeException,
    RocketConnectionException,
)
from rocketchat_API.rocketchat import RocketChat

STATE_VERSION = 1.2
DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
SHORT_DATE_FORMAT = "%Y-%m-%d"
ONE_DAY = datetime.timedelta(days=1)
ONE_MICROSECOND = datetime.timedelta(microseconds=1)
NULL_DATE = datetime.datetime(1, 1, 1)
STATE_DATE_FIELDS = ("lastsaved", "begintime", "lastmessage")

MAX_RETRIES = 5
BASE_RETRY_DELAY = 2
MAX_RETRY_DELAY = 300
MAX_POLITE_PAUSE = 10

DEFAULT_PAGE_SIZE = 100
INITIAL_WINDOW_DAYS = 7
MAX_WINDOW_DAYS = 365
MAX_PAGES_PER_WINDOW = 20

MAX_NAME_BYTES = 100

ROOM_LIST_METHODS = {
    "channels": "channels.list.joined",
    "ims": "dm.list",
    "groups": "groups.list",
}
HISTORY_METHODS = {
    "channels": "channels.history",
    "ims": "dm.history",
    "groups": "groups.history",
}


class ExportError(Exception):
    """An expected failure with a message for the user."""


class AuthenticationError(ExportError):
    """The server rejected the credentials, so no other request can succeed."""


def utc_now() -> datetime.datetime:
    """Return the current UTC time without tzinfo, to match the saved state."""
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def start_of_day(value: datetime.datetime) -> datetime.datetime:
    """Return midnight on the day of value."""
    return value.replace(hour=0, minute=0, second=0, microsecond=0)


def end_of_day(value: datetime.datetime) -> datetime.datetime:
    """Return the last microsecond of the day of value."""
    return value.replace(hour=23, minute=59, second=59, microsecond=999999)


def last_complete_day_end() -> datetime.datetime:
    """Return the end of yesterday in UTC."""
    return start_of_day(utc_now()) - ONE_MICROSECOND


def get_rocketchat_timestamp(in_date: datetime.datetime) -> str:
    """Return the date as a Rocket.Chat timestamp, which has milliseconds."""
    return in_date.strftime(DATE_FORMAT)[:-4] + "Z"


def safe_filename(name: str) -> str:
    """Return the name with unsafe characters replaced and its length limited."""
    cleaned = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "_", name)
    cleaned = cleaned.encode("utf-8")[:MAX_NAME_BYTES].decode("utf-8", "ignore")
    return cleaned.strip(". ") or "room"


def write_atomic(path: str, content: bytes) -> None:
    """Write a file so that an interrupted write leaves the old file in place."""
    temp_path = path + ".tmp"
    with open(temp_path, "wb") as f:
        f.write(content)
    os.replace(temp_path, path)


def encode_jsonl_gz(messages: list[dict[str, Any]]) -> bytes:
    """Return messages encoded as gzipped newline-delimited JSON."""
    lines = "".join(
        json.dumps(message, ensure_ascii=False, separators=(",", ":")) + "\n"
        for message in messages
    )
    return gzip.compress(lines.encode("utf-8"), compresslevel=6, mtime=0)


class Config:
    """Validated settings from the configuration file."""

    def __init__(self, config_file: str) -> None:
        self._file = config_file
        self._parser = configparser.ConfigParser()
        try:
            with open(config_file, encoding="utf-8") as f:
                self._parser.read_file(f)
        except (OSError, UnicodeDecodeError, configparser.Error) as e:
            raise ExportError(
                f"Cannot read config file {config_file}: {e}\n"
                "Copy settings.cfg.EXAMPLE to settings.cfg to create one."
            ) from e

        self.output_dir = self._required("files", "history_output_dir")
        self.state_file = os.path.join(
            self.output_dir, self._required("files", "history_statefile")
        )
        self.server = self._required("rc-api", "server").rstrip("/")
        self.polite_pause = self._integer("pause_seconds", default=1, minimum=0)
        self.page_size = self._integer("page_size", default=DEFAULT_PAGE_SIZE, minimum=1)
        self.user_id = self._get("rc-api", "user_id")
        self.auth_token = self._get("rc-api", "auth_token")
        self.username = self._get("rc-api", "user")
        self.password = self._get("rc-api", "pass")
        self.log_level = (self._get("logging", "level") or "INFO").upper()
        self.has_old_count_setting = bool(self._get("rc-api", "max_msg_count_per_day"))

    def _get(self, section: str, key: str) -> str | None:
        try:
            return self._parser.get(section, key, fallback=None) or None
        except configparser.InterpolationError as e:
            raise ExportError(
                f"Invalid value for {key} in {self._file}. Write a literal % as %%."
            ) from e

    def _required(self, section: str, key: str) -> str:
        value = self._get(section, key)
        if value is None:
            raise ExportError(f"Missing setting {key} in section [{section}] of {self._file}")
        return value

    def _integer(self, key: str, default: int, minimum: int) -> int:
        value = self._get("rc-api", key)
        if value is None:
            return default
        if not value.isdecimal() or int(value) < minimum:
            raise ExportError(f"{key} must be a whole number of at least {minimum}, not {value!r}")
        return int(value)

    def has_token_auth(self) -> bool:
        """Return whether token-based authentication is configured."""
        return bool(self.user_id and self.auth_token)

    def has_password_auth(self) -> bool:
        """Return whether username and password authentication is configured."""
        return bool(self.username and self.password)


class _StateUnpickler(pickle.Unpickler):
    """Unpickler that only allows the types that old state files contain."""

    def find_class(self, module: str, name: str) -> Any:
        if (module, name) in {("datetime", "datetime"), ("_codecs", "encode")}:
            return super().find_class(module, name)
        raise pickle.UnpicklingError(f"unexpected type {module}.{name}")


class StateManager:
    """Loads and saves the export progress of each room."""

    def __init__(self, state_file: str, logger: logging.Logger, readonly: bool = False) -> None:
        self.state_file = state_file
        self.logger = logger
        self.readonly = readonly
        self.room_state: dict[str, Any] = {"_meta": {"schema_version": STATE_VERSION}}
        self._needs_backup = False

    def load(self) -> dict[str, Any]:
        """Load the state file, or start with empty state if there is none."""
        if not os.path.isfile(self.state_file):
            self.logger.info("No state file at %s, starting fresh", self.state_file)
            return self.room_state

        with open(self.state_file, "rb") as f:
            content = f.read()
        try:
            self.room_state = self._decode(content)
        except Exception as e:  # Corrupt pickle data can raise almost any exception.
            raise ExportError(
                f"Cannot read state file {self.state_file}: {e}\n"
                "Restore it from a backup, or move it away to export everything again."
            ) from e
        self.logger.info("Loaded state with %d rooms", len(self.room_state) - 1)
        return self.room_state

    def _decode(self, content: bytes) -> dict[str, Any]:
        """Decode JSON state, or the pickle state that version 1.1 and older wrote."""
        if content.lstrip()[:1] in (b"{", b"["):
            state = json.loads(content)
        else:
            state = _StateUnpickler(io.BytesIO(content)).load()
            self._needs_backup = True
        if not isinstance(state, dict):
            raise ValueError("unexpected content")

        version = state.pop("_meta", {"schema_version": 1.0})["schema_version"]
        if version > STATE_VERSION:
            raise ValueError(f"version {version} is newer than this program supports")
        old_types = {"direct": "ims", "channel": "channels"}
        for room in state.values():
            room["type"] = old_types.get(room["type"], room["type"])
            for field in STATE_DATE_FIELDS:
                if isinstance(room[field], str):
                    room[field] = datetime.datetime.fromisoformat(room[field])
        return {"_meta": {"schema_version": STATE_VERSION}, **state}

    def save(self) -> None:
        """Save the state file, unless in readonly mode."""
        if self.readonly:
            return
        if self._needs_backup:
            shutil.copy2(self.state_file, self.state_file + ".bak")
            self.logger.info("Converted state to JSON, old state is in %s.bak", self.state_file)
            self._needs_backup = False
        content = json.dumps(self.room_state, indent=2, default=datetime.datetime.isoformat)
        write_atomic(self.state_file, content.encode("utf-8"))

    def update_rooms(
        self, rooms: list[dict[str, Any]], room_type: str, own_username: str | None
    ) -> list[str]:
        """Add new rooms, refresh names and last message times, and return the room IDs."""
        for room in rooms:
            state = self.room_state.setdefault(
                room["_id"],
                {
                    "lastsaved": NULL_DATE,
                    "begintime": start_of_day(parse_timestamp(room["ts"])),
                },
            )
            state["name"] = get_room_name(room, own_username)
            state["type"] = room_type
            state["lastmessage"] = parse_timestamp(room["lm"]) if room.get("lm") else NULL_DATE
        return [room["_id"] for room in rooms]


def parse_timestamp(value: str) -> datetime.datetime:
    """Parse a Rocket.Chat timestamp."""
    return datetime.datetime.strptime(value, DATE_FORMAT)


def get_room_name(room: dict[str, Any], own_username: str | None) -> str:
    """Return the room name, or a name from the other members of a direct message."""
    if room.get("name"):
        return room["name"]
    others = [name for name in room.get("usernames") or [] if name != own_username]
    return "direct-" + ("-".join(others) or room["_id"])


def calculate_start_time(
    room: dict[str, Any], start_time: datetime.datetime | None
) -> datetime.datetime:
    """Return the first day to export.

    An explicit start wins over saved progress. The result is always midnight, because a
    partial day would overwrite the file for the full day.
    """
    if start_time is not None:
        return max(room["begintime"], start_time)
    if room["lastsaved"] != NULL_DATE:
        return start_of_day(room["lastsaved"] + ONE_MICROSECOND)
    return room["begintime"]


def calculate_range(
    room: dict[str, Any], start_time: datetime.datetime | None, end_time: datetime.datetime
) -> tuple[datetime.datetime, datetime.datetime] | None:
    """Return the first and last moment to export, or None if there is nothing new."""
    oldest = calculate_start_time(room, start_time)
    latest = min(end_time, end_of_day(room["lastmessage"]))
    return (oldest, latest) if oldest <= latest else None


class RocketChatExporter:
    """Fetches rooms and messages from the server and writes them to files."""

    def __init__(self, config: Config, logger: logging.Logger, state: StateManager) -> None:
        self.config = config
        self.logger = logger
        self.state = state
        self.polite_pause = config.polite_pause
        self.username: str | None = None
        self.rocket: RocketChat | None = None

    def connect(self) -> None:
        """Log in and verify the connection."""
        self.logger.info("Connecting to %s", self.config.server)
        if self.config.has_token_auth():
            credentials = {
                "user_id": self.config.user_id,
                "auth_token": self.config.auth_token,
            }
        elif self.config.has_password_auth():
            credentials = {"user": self.config.username, "password": self.config.password}
        else:
            raise ExportError(
                "No credentials found. Set user_id and auth_token, or user and pass, "
                "in the [rc-api] section of the config file."
            )

        try:
            self.rocket = RocketChat(server_url=self.config.server, **credentials)
        except RocketAuthenticationException as e:
            raise AuthenticationError("Login failed: wrong username or password") from e
        except (RocketConnectionException, requests.RequestException) as e:
            raise ExportError(f"Login failed: {e or 'unexpected server response'}") from e
        self.username = self._api_get("me").get("username")
        self.logger.info("Connected as %s", self.username)

    def fetch_rooms(self) -> list[str]:
        """Update the state with all current rooms and return their IDs."""
        room_ids = []
        for room_type, method in ROOM_LIST_METHODS.items():
            rooms, _ = self._fetch_all(method, room_type)
            room_ids += self.state.update_rooms(rooms, room_type, self.username)
        return room_ids

    def export_room(
        self,
        room_id: str,
        start_time: datetime.datetime | None,
        end_time: datetime.datetime,
    ) -> None:
        """Export one room in windows of whole days.

        Progress is saved after each window, except when start_time is set. The days before
        start_time might not be exported, so saved progress would hide them from later runs.
        """
        room = self.state.room_state[room_id]
        export_range = calculate_range(room, start_time, end_time)
        if export_range is None:
            self.logger.info("%s: nothing new", room["name"])
            return

        oldest, end = export_range
        self.logger.info("%s: exporting %s to %s", room["name"], oldest.date(), end.date())
        window_days = INITIAL_WINDOW_DAYS
        while oldest <= end:
            latest = min(oldest + window_days * ONE_DAY - ONE_MICROSECOND, end)
            messages, pages = self._fetch_all(
                HISTORY_METHODS[room["type"]],
                "messages",
                roomId=room_id,
                inclusive="true",
                oldest=get_rocketchat_timestamp(oldest),
                latest=get_rocketchat_timestamp(latest),
            )
            self._save_messages(room_id, room["name"], messages)
            self.logger.info(
                "  %s to %s: %d messages", oldest.date(), latest.date(), len(messages)
            )

            if start_time is None:
                saved = min(latest, last_complete_day_end())
                room["lastsaved"] = max(room["lastsaved"], saved)
                self.state.save()

            if len(messages) < self.config.page_size:
                window_days = min(window_days * 2, MAX_WINDOW_DAYS)
            elif pages > MAX_PAGES_PER_WINDOW:
                window_days = max(window_days // 2, 1)
            oldest = latest + ONE_MICROSECOND

    def _save_messages(self, room_id: str, name: str, messages: list[dict[str, Any]]) -> None:
        """Write one gzipped JSON Lines file for each day that has messages."""
        days: dict[str, list[dict[str, Any]]] = {}
        for message in messages:
            days.setdefault(message["ts"][:10], []).append(message)
        for day, day_messages in days.items():
            filename = f"{day}-{safe_filename(name)}-{safe_filename(room_id)}.jsonl.gz"
            write_atomic(
                os.path.join(self.config.output_dir, filename),
                encode_jsonl_gz(day_messages),
            )

    def _fetch_all(self, method: str, key: str, **params: Any) -> tuple[list[dict[str, Any]], int]:
        """Fetch every page of a list and return the unique items and the page count.

        Only an empty page ends the list. A short page can mean that the server caps the page
        size, which is why this does not use the pagination in rocketchat_API.
        """
        items: dict[str, dict[str, Any]] = {}
        offset = pages = 0
        previous_ids: list[str] = []
        while True:
            data = self._api_get(method, count=self.config.page_size, offset=offset, **params)
            pages += 1
            page = data.get(key) or []
            if not page:
                return list(items.values()), pages
            ids = [item["_id"] for item in page]
            if ids == previous_ids:
                raise ExportError(f"{method} returned the same page twice")
            for item in page:
                items.setdefault(item["_id"], item)
            previous_ids = ids
            offset += len(page)

    def _api_get(self, method: str, **params: Any) -> dict[str, Any]:
        """Call the API, retry temporary failures, and pause after a success."""
        for attempt in range(1, MAX_RETRIES + 1):
            delay = min(BASE_RETRY_DELAY * 2 ** (attempt - 1), MAX_RETRY_DELAY)
            self.logger.debug("GET %s %s (attempt %d)", method, params, attempt)
            try:
                data = self.rocket.call_api_get(method, **params)
                if isinstance(data, dict):
                    if data.get("success"):
                        sleep(self.polite_pause)
                        return data
                    raise RocketApiException(200, "", data)
                error = "response is not JSON"
            except (RocketApiException, RocketBadStatusCodeException) as e:
                error = str(e)
                delay = self._get_retry_delay(method, e.status_code, error, delay)
            except (
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,
            ) as e:
                error = str(e)
            except requests.RequestException as e:
                raise ExportError(f"{method} failed: {e}") from e

            if attempt < MAX_RETRIES:
                self.logger.warning("%s failed: %s. Retrying in %ds", method, error, delay)
                sleep(delay)
        raise ExportError(f"{method} failed after {MAX_RETRIES} attempts: {error}")

    def _get_retry_delay(self, method: str, status: int, error: str, delay: int) -> int:
        """Return the seconds to wait before a retry, or raise if a retry cannot help."""
        if status == 401:
            raise AuthenticationError(f"The server rejected the credentials: {error}")
        if status == 429 or "too-many-requests" in error:
            slower = min(max(self.polite_pause * 2, 1), MAX_POLITE_PAUSE)
            self.polite_pause = max(self.polite_pause, slower)
            match = re.search(r"must wait (\d+) seconds", error, re.IGNORECASE)
            delay = int(match.group(1)) if match else delay
            if delay > MAX_RETRY_DELAY:
                raise ExportError(f"Rate limit wait of {delay}s is too long, try again later")
            return delay
        if status >= 500:
            return delay
        raise ExportError(f"{method} failed: {error}")


def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """Return a logger that writes everything to a file and log_level to the console."""
    logger = logging.getLogger("export_history")
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()

    file_handler = logging.FileHandler("export_history.log", encoding="utf-8")
    console_handler = logging.StreamHandler()
    console_handler.setLevel(getattr(logging, log_level, logging.INFO))
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    for handler in (file_handler, console_handler):
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


def parse_date(value: str) -> datetime.datetime:
    """Parse a YYYY-MM-DD command line date."""
    try:
        return datetime.datetime.strptime(value, SHORT_DATE_FORMAT)
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"{value!r} is not a YYYY-MM-DD date") from e


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Download Rocket.Chat history as one gzipped JSON Lines file per room per day."
    )
    parser.add_argument("configfile", help="location of the configuration file")
    parser.add_argument(
        "-s",
        "--datestart",
        type=parse_date,
        metavar="YYYY-MM-DD",
        help="first UTC day to export (saved progress is ignored and not changed)",
    )
    parser.add_argument(
        "-e",
        "--dateend",
        type=parse_date,
        metavar="YYYY-MM-DD",
        help="last UTC day to export (default: yesterday)",
    )
    parser.add_argument(
        "-r",
        "--readonlystate",
        action="store_true",
        help="do not create or update the state file",
    )
    parser.add_argument(
        "--room",
        action="append",
        default=[],
        metavar="PATTERN",
        help="only export rooms with this name or ID (repeatable, * is a wildcard)",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="PATTERN",
        help="skip rooms with this name or ID (repeatable, * is a wildcard)",
    )
    preview = parser.add_mutually_exclusive_group()
    preview.add_argument("--list-rooms", action="store_true", help="list rooms and exit")
    preview.add_argument(
        "--dry-run", action="store_true", help="show the days to export for each room and exit"
    )
    args = parser.parse_args(argv)
    if args.datestart and args.dateend and args.datestart > args.dateend:
        parser.error("--datestart is after --dateend")
    return args


def select_rooms(
    room_ids: list[str], state: dict[str, Any], include: list[str], exclude: list[str]
) -> list[str]:
    """Return the room IDs that match the include and exclude patterns."""

    def matches(room_id: str, pattern: str) -> bool:
        return room_id == pattern or fnmatch.fnmatchcase(state[room_id]["name"], pattern)

    for pattern in include:
        if not any(matches(room_id, pattern) for room_id in room_ids):
            raise ExportError(f"No room matches {pattern!r}. Use --list-rooms to see all rooms.")
    return [
        room_id
        for room_id in room_ids
        if (not include or any(matches(room_id, p) for p in include))
        and not any(matches(room_id, p) for p in exclude)
    ]


def print_preview(
    room_ids: list[str],
    state: dict[str, Any],
    dry_run: bool,
    start_time: datetime.datetime | None,
    end_time: datetime.datetime,
) -> None:
    """Print each room, and the days to export if dry_run is set."""
    for room_id in room_ids:
        room = state[room_id]
        line = f"{room['type']:<9} {room_id:<36} {room['name']}"
        if dry_run:
            days = calculate_range(room, start_time, end_time)
            line += f": {days[0].date()} to {days[1].date()}" if days else ": nothing new"
        print(line)


def run(args: argparse.Namespace, config: Config, logger: logging.Logger) -> int:
    """Export the selected rooms and return the exit code."""
    if config.has_old_count_setting:
        logger.warning("max_msg_count_per_day is no longer used, you can remove it")
    preview = args.list_rooms or args.dry_run
    if not preview:
        os.makedirs(config.output_dir, exist_ok=True)

    end_time = end_of_day(args.dateend) if args.dateend else last_complete_day_end()
    state = StateManager(config.state_file, logger, readonly=args.readonlystate or preview)
    state.load()
    exporter = RocketChatExporter(config, logger, state)
    exporter.connect()
    all_room_ids = exporter.fetch_rooms()
    state.save()
    room_ids = select_rooms(all_room_ids, state.room_state, args.room, args.exclude)

    if preview:
        print_preview(room_ids, state.room_state, args.dry_run, args.datestart, end_time)
        return 0

    failures = []
    for number, room_id in enumerate(room_ids, start=1):
        logger.info("Room %d of %d", number, len(room_ids))
        try:
            exporter.export_room(room_id, args.datestart, end_time)
        except AuthenticationError:
            raise
        except ExportError as e:
            name = state.room_state[room_id]["name"]
            logger.error("%s: %s", name, e)
            failures.append(f"{name} ({room_id}): {e}")

    if failures:
        logger.error(
            "%d of %d rooms failed:\n  %s", len(failures), len(room_ids), "\n  ".join(failures)
        )
        return 1
    logger.info("Export completed successfully")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the command line program and return the exit code."""
    args = parse_arguments(argv)
    try:
        config = Config(args.configfile)
        logger = setup_logging(config.log_level)
    except (ExportError, OSError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1

    try:
        return run(args, config, logger)
    except (ExportError, OSError) as e:
        logger.error("Export stopped: %s", e)
        return 1
    except KeyboardInterrupt:
        logger.warning("Interrupted. Run the same command again to resume.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
