"""
Description:
    Download and store raw JSON channel history for joined standard
    channels and direct messages. Specify start and/or end date bounds
    or use defaults of room creation and yesterday (respectively)

Dependencies:
    pipenv install
        rocketchat_API - Python API wrapper for Rocket.Chat
            https://github.com/jadolg/rocketchat_API
            (pipenv install rocketchat_API)

    Actual Rocket.Chat API
        https://rocket.chat/docs/developer-guides/rest-api/channels/history/

Configuration:
    settings.cfg contains Rocket.Chat login information and file paths

Commands:
    pipenv run python export_history.py settings.cfg
    pipenv run python export_history.py -s 2000-01-01 -e 2018-01-01 -r settings.cfg
    etc

Notes:
    None

Author:
    Ben Willard <willardb@gmail.com> (https://github.com/willardb)
"""

import datetime
import pickle
import os
import json
import logging
import pprint
import argparse
import configparser
import re
from time import sleep
from typing import Any, Dict, NoReturn, Optional, Tuple
from rocketchat_API.rocketchat import RocketChat


VERSION = 1.1
DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
SHORT_DATE_FORMAT = "%Y-%m-%d"
ONE_DAY = datetime.timedelta(days=1)
TODAY = datetime.datetime.today()
YESTERDAY = TODAY - ONE_DAY
NULL_DATE = datetime.datetime(1, 1, 1, 0, 0, 0, 0)

MAX_RETRIES = 5
BASE_RETRY_DELAY = 2
MAX_RETRY_DELAY = 300


class _HistoryResponse:
    """Wrapper for history API results (supports both response objects and generators)."""

    def __init__(self, data: Dict[str, Any]) -> None:
        self._data = data

    def json(self) -> Dict[str, Any]:
        return self._data

    @property
    def text(self) -> str:
        return json.dumps(self._data)


def _wrap_history_result(result: Any) -> Any:
    """Return a response-like object with .json() and .text. Handles generator from newer rocketchat_API."""
    if hasattr(result, "json") and callable(result.json):
        return result
    # Generator or list of messages from rocketchat_API
    messages = list(result) if hasattr(result, "__iter__") and not isinstance(result, (dict, str)) else result
    return _HistoryResponse({"success": True, "messages": messages})


class RateLimitError(Exception):
    """Raised when API rate limit is exceeded"""

    pass


class ExportError(Exception):
    """Base exception for export errors"""

    pass


class Config:
    """Configuration container"""

    def __init__(self, config_file: str) -> None:
        self.config = configparser.ConfigParser()
        self.config.read(config_file)

    @property
    def polite_pause(self) -> int:
        return int(self.config["rc-api"]["pause_seconds"])

    @property
    def count_max(self) -> int:
        return int(self.config["rc-api"]["max_msg_count_per_day"])

    @property
    def output_dir(self) -> str:
        return self.config["files"]["history_output_dir"]

    @property
    def state_file(self) -> str:
        return (
            self.output_dir.rstrip("/")
            + "/"
            + self.config["files"]["history_statefile"]
        )

    @property
    def user_id(self) -> Optional[str]:
        """Get user_id if available, otherwise None"""
        return self.config.get("rc-api", "user_id", fallback=None)

    @property
    def auth_token(self) -> Optional[str]:
        """Get auth_token if available, otherwise None"""
        return self.config.get("rc-api", "auth_token", fallback=None)

    @property
    def username(self) -> Optional[str]:
        """Get username if available, otherwise None"""
        return self.config.get("rc-api", "user", fallback=None)

    @property
    def password(self) -> Optional[str]:
        """Get password if available, otherwise None"""
        return self.config.get("rc-api", "pass", fallback=None)

    def has_token_auth(self) -> bool:
        """Check if token-based authentication is configured"""
        return self.user_id is not None and self.auth_token is not None

    def has_password_auth(self) -> bool:
        """Check if username/password authentication is configured"""
        return self.username is not None and self.password is not None

    @property
    def server(self) -> str:
        return self.config["rc-api"]["server"]

    @property
    def log_level(self) -> str:
        """Get logging level from config, default to INFO"""
        return self.config.get("logging", "level", fallback="INFO").upper()


class StateManager:
    """Manages room state persistence"""

    def __init__(self, state_file: str, logger: logging.Logger, readonly: bool = False):
        self.state_file = state_file
        self.logger = logger
        self.readonly = readonly
        self.room_state = {}

    def load(self) -> Dict[str, Any]:
        """Load state from file or create new state if file doesn't exist"""
        if os.path.isfile(self.state_file):
            self._load_existing_state()
        else:
            self._create_new_state()

        return self.room_state

    def _load_existing_state(self) -> None:
        """Load and validate existing state file"""
        self.logger.info("Loading state from %s", self.state_file)

        with open(self.state_file, "rb") as sf:
            self.room_state = pickle.load(sf)

        num_rooms = len([k for k in self.room_state.keys() if k != "_meta"])
        self.logger.info("Loaded state with %d rooms", num_rooms)

        schema_version = (
            1.0
            if "_meta" not in self.room_state
            else self.room_state["_meta"]["schema_version"]
        )
        if schema_version < VERSION:
            self._upgrade_schema(schema_version)

    def _create_new_state(self) -> None:
        """Create new empty state"""
        self.logger.info("Creating new state file")
        self.room_state = {"_meta": {"schema_version": VERSION}}

    def save(self) -> None:
        """Save state to file (unless in readonly mode)"""
        if self.readonly:
            self.logger.debug("Readonly mode: skipping state save")
            return

        with open(self.state_file, "wb") as sf:
            pickle.dump(self.room_state, sf)

    def _upgrade_schema(self, old_schema_version: float) -> None:
        """Modify the data in the saved state file as needed for new versions"""
        cur_schema_version = old_schema_version
        self.logger.info(
            "State schema version of %s is less than current version of %s",
            str(old_schema_version),
            str(VERSION),
        )

        if cur_schema_version < 1.1:
            self.logger.info("Upgrading %s to 1.1...", str(cur_schema_version))
            t_typemap = {"direct": "ims", "channel": "channels"}
            for t_id in self.room_state:
                if t_id != "_meta":
                    self.room_state[t_id]["type"] = t_typemap.get(
                        self.room_state[t_id]["type"], self.room_state[t_id]["type"]
                    )
            self.room_state["_meta"] = {"schema_version": 1.1}
            self.logger.info("Finished %s to 1.1...", str(cur_schema_version))
            cur_schema_version = self.room_state["_meta"]["schema_version"]
            self.logger.debug("\n%s", pprint.pformat(self.room_state))

    def assemble_state(self, room_json: Dict[str, Any], room_type: str) -> None:
        """Build the state_array that tracks what needs to be saved"""
        for channel in room_json.get(room_type, []):
            if channel["_id"] not in self.room_state:
                self.room_state[channel["_id"]] = {
                    "name": channel.get("name", f"direct-{channel['_id']}"),
                    "type": room_type,
                    "lastsaved": NULL_DATE,
                    "begintime": (
                        datetime.datetime.strptime(channel["ts"], DATE_FORMAT).replace(
                            hour=0, minute=0, second=0, microsecond=0
                        )
                    ),
                }

            if channel.get("lm"):
                lm = datetime.datetime.strptime(channel["lm"], DATE_FORMAT)
            else:
                lm = NULL_DATE
            self.room_state[channel["_id"]]["lastmessage"] = lm


class RocketChatExporter:
    """Main exporter class"""

    rocket: Optional[RocketChat] = None
    state_manager: Optional['StateManager'] = None
    polite_pause: int

    def __init__(self, config: Config, logger: logging.Logger) -> None:
        self.config = config
        self.logger = logger
        self.polite_pause = config.polite_pause

    def connect(self) -> None:
        """Initialize and verify RocketChat API connection"""
        self.logger.info("Connecting to Rocket.Chat server: %s", self.config.server)

        # Try token authentication first, fall back to username/password
        if self.config.has_token_auth():
            self.logger.info("Using token-based authentication")
            self.rocket = RocketChat(
                user_id=self.config.user_id,
                auth_token=self.config.auth_token,
                server_url=self.config.server,
            )
        elif self.config.has_password_auth():
            self.logger.info("Using username/password authentication")
            self.rocket = RocketChat(
                user=self.config.username,
                password=self.config.password,
                server_url=self.config.server,
            )
        else:
            raise ExportError(
                "No valid authentication credentials found in settings file. "
                "Please provide either:\n"
                "  1. user_id and auth_token, or\n"
                "  2. user and pass\n"
                "in the [rc-api] section of your settings.cfg file."
            )

        me = self.rocket.me()
        if me['success'] == True:
            self.logger.info("Successfully connected")

        sleep(self.polite_pause)

    def fetch_rooms(self, state_manager: StateManager) -> None:
        """Fetch all rooms and update state with room metadata"""
        self.logger.info("Fetching room list from server")

        self._fetch_and_assemble_room_type(state_manager, "channels")
        self._fetch_and_assemble_room_type(state_manager, "ims")
        self._fetch_and_assemble_room_type(state_manager, "groups")

        state_manager.save()
        self.logger.info("Room state updated")

    def _fetch_and_assemble_room_type(
        self, state_manager: StateManager, room_type: str
    ) -> None:
        """Fetch rooms of a specific type and add to state"""
        if room_type == "channels":
            rooms_json = {"channels": list(self.rocket.channels_list_joined())}
        elif room_type == "ims":
            rooms_json = {"ims": list(self.rocket.dm_list())}
        elif room_type == "groups":
            rooms_json = {"groups": list(self.rocket.groups_list())}
        else:
            raise ValueError(f"Unknown room type: {room_type}")

        state_manager.assemble_state(rooms_json, room_type)
        sleep(self.polite_pause)

    def _get_history_with_retry(
        self,
        channel_id: str,
        channel_type: str,
        t_oldest: datetime.datetime,
        t_latest: datetime.datetime,
    ) -> Any:
        """Fetch history with exponential backoff retry logic"""
        retry_count = 0

        while retry_count < MAX_RETRIES:
            retry_count += 1
            self.logger.debug("invoking API to get messages (attempt %d)", retry_count)

            try:
                history_data_obj = self._call_history_api(
                    channel_id, channel_type, t_oldest, t_latest
                )

                try:
                    history_data = history_data_obj.json()
                except json.decoder.JSONDecodeError as e:
                    self.logger.error("Error parsing API response: %s", e)
                    if retry_count < MAX_RETRIES:
                        delay = min(
                            BASE_RETRY_DELAY * (2 ** (retry_count - 1)), MAX_RETRY_DELAY
                        )
                        self.logger.info("Retrying in %d seconds...", delay)
                        sleep(delay)
                        continue
                    raise ExportError(
                        f"Failed to parse JSON after {MAX_RETRIES} retries"
                    ) from e

                if not history_data.get("success", False):
                    self._handle_api_error(history_data, retry_count)
                    continue

                return history_data_obj

            except RateLimitError:
                if retry_count >= MAX_RETRIES:
                    raise
                continue

        raise ExportError(f"Failed to fetch history after {MAX_RETRIES} retries")

    def _call_history_api(
        self,
        channel_id: str,
        channel_type: str,
        t_oldest: datetime.datetime,
        t_latest: datetime.datetime,
    ) -> Any:
        """Call the appropriate history API based on channel type"""
        api_params = {
            "count": self.config.count_max,
            "inclusive": "true",
            "latest": get_rocketchat_timestamp(t_latest),
            "oldest": get_rocketchat_timestamp(t_oldest),
        }

        if channel_type == "channels":
            result = self.rocket.channels_history(channel_id, **api_params)
        elif channel_type == "ims":
            result = self.rocket.dm_history(channel_id, **api_params)
        elif channel_type == "groups":
            result = self.rocket.groups_history(channel_id, **api_params)
        else:
            raise ExportError(f"Unknown channel type: {channel_type}")
        return _wrap_history_result(result)

    def _handle_api_error(
        self, history_data: Dict[str, Any], retry_count: int
    ) -> None:
        """Handle API errors with appropriate retry logic"""
        error_text = history_data.get("error", "Unknown error")
        self.logger.error("API error: %s", error_text)

        if "error-too-many-requests" in error_text:
            self._handle_rate_limit_error(error_text)
        else:
            raise ExportError(f"Unhandled API error: {error_text}")

    def _handle_rate_limit_error(self, error_text: str) -> NoReturn:
        """Handle rate limit errors with appropriate wait time"""
        seconds_search = re.search(
            r"must wait (\d+) seconds", error_text, re.IGNORECASE
        )
        if not seconds_search:
            raise ExportError("Cannot parse rate limit wait time from error message")

        seconds_to_wait = int(seconds_search.group(1))

        if seconds_to_wait >= MAX_RETRY_DELAY:
            raise ExportError(f"Rate limit wait time too long: {seconds_to_wait}s")

        self.logger.warning(
            "Rate limited. Waiting %d seconds and adjusting pause...", seconds_to_wait
        )
        self.polite_pause = max(self.polite_pause, seconds_to_wait)
        sleep(seconds_to_wait)
        raise RateLimitError(f"Rate limit: wait {seconds_to_wait} seconds")

    def export_room(
        self,
        channel_id: str,
        channel_data: Dict[str, Any],
        start_time: Optional[datetime.datetime],
        end_time: datetime.datetime,
    ) -> datetime.datetime:
        """Export messages for a single room, day by day.
        State is saved after each day to enable resumption on interruption.
        """
        self._log_room_export_start(channel_id, channel_data, start_time, end_time)

        t_oldest = self._calculate_start_time(channel_data, start_time)

        self._log_export_range(t_oldest, end_time, channel_data["lastmessage"])

        while (t_oldest < end_time) and (t_oldest < channel_data["lastmessage"]):
            t_latest = t_oldest + ONE_DAY - datetime.timedelta(microseconds=1)

            self._export_single_day(channel_id, channel_data, t_oldest, t_latest)
            self._update_state(channel_id, t_latest)

            t_oldest += ONE_DAY
            sleep(self.polite_pause)

        self.logger.info("------------------------\n")
        return end_time

    def _log_room_export_start(
        self,
        channel_id: str,
        channel_data: Dict[str, Any],
        start_time: Optional[datetime.datetime],
        end_time: datetime.datetime,
    ) -> None:
        """Log the start of room export with key details"""
        self.logger.info("------------------------")
        self.logger.info("Processing room: %s (%s)", channel_data["name"], channel_id)
        self.logger.debug("Date range: %s to %s", start_time, end_time)
        self.logger.debug("Last saved: %s", channel_data["lastsaved"])

    def _log_export_range(
        self,
        t_oldest: datetime.datetime,
        end_time: datetime.datetime,
        last_message: datetime.datetime,
    ) -> None:
        """Log the actual range of messages to be exported"""
        if (t_oldest < end_time) and (t_oldest < last_message):
            self.logger.info("Exporting messages in time range: %s to %s", t_oldest, end_time)
        else:
            self.logger.info(
                "No messages to export in range: %s to %s", t_oldest, end_time
            )

    def _export_single_day(
        self,
        channel_id: str,
        channel_data: Dict[str, Any],
        t_oldest: datetime.datetime,
        t_latest: datetime.datetime,
    ) -> None:
        """Export messages for a single day"""
        self.logger.info("Processing day: %s", t_oldest.date())

        history_data_obj = self._get_history_with_retry(
            channel_id, channel_data["type"], t_oldest, t_latest
        )
        history_data = history_data_obj.json()

        num_messages = len(history_data.get("messages", []))
        self.logger.info("  Found %d messages", num_messages)

        if num_messages > self.config.count_max:
            self.logger.error(
                "  Too many messages for this day (%d > %d). SKIPPING.",
                num_messages,
                self.config.count_max,
            )
        elif num_messages > 0:
            self._save_messages(t_oldest, channel_data["name"], history_data_obj.text)

    def _update_state(self, channel_id: str, t_latest: datetime.datetime) -> None:
        """Update and persist the state after processing a day"""
        if self.state_manager is not None:
            self.state_manager.room_state[channel_id]["lastsaved"] = t_latest
            self.state_manager.save()

    def _calculate_start_time(
        self, channel_data: Dict[str, Any], start_time: Optional[datetime.datetime]
    ) -> datetime.datetime:
        """Calculate the starting time for message export.

        Priority:
        1. Use explicit start_time if provided (respecting channel begin time)
        2. Resume from last saved point if available
        3. Start from channel creation time
        """
        if start_time is not None:
            return max(channel_data["begintime"], start_time)

        if channel_data["lastsaved"] != NULL_DATE:
            return channel_data["lastsaved"] + datetime.timedelta(microseconds=1)

        return channel_data["begintime"]

    def _save_messages(
        self, date: datetime.datetime, room_name: str, content: str
    ) -> None:
        """Save messages to file"""
        filename = os.path.join(
            self.config.output_dir, f"{date.strftime('%Y-%m-%d')}-{room_name}.json"
        )
        with open(filename, "wb") as f:
            f.write(content.encode("utf-8").strip())


def get_rocketchat_timestamp(in_date: datetime.datetime) -> str:
    """Take in a date and return it converted to a Rocket.Chat timestamp"""
    s = in_date.strftime(DATE_FORMAT)
    return s[:-4] + "Z"


def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """Configure and return logger with specified log level"""
    # Convert string log level to logging constant
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)

    logger = logging.getLogger("export_history")
    logger.setLevel(logging.DEBUG)  # Set to DEBUG to allow handlers to filter

    fh = logging.FileHandler("export_history.log")
    fh.setLevel(logging.DEBUG)  # Always log DEBUG to file

    ch = logging.StreamHandler()
    ch.setLevel(numeric_level)  # Use configured level for console

    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )
    fh.setFormatter(formatter)
    ch.setFormatter(formatter)

    logger.addHandler(fh)
    logger.addHandler(ch)
    logger.propagate = False

    return logger


def parse_arguments() -> argparse.Namespace:
    """Parse command line arguments"""
    argparser_main = argparse.ArgumentParser()
    argparser_main.add_argument("configfile", help="Location of configuration file")
    argparser_main.add_argument(
        "-s",
        "--datestart",
        help="Datetime to use for global starting point e.g. 2016-01-01 (implied T00:00:00.000Z)",
    )
    argparser_main.add_argument(
        "-e",
        "--dateend",
        help="Datetime to use for global ending point e.g. 2016-01-01 (implied T23:59:59.999Z)",
    )
    argparser_main.add_argument(
        "-r",
        "--readonlystate",
        help="Do not create or update history state file.",
        action="store_true",
    )
    return argparser_main.parse_args()


def parse_dates(
    args: argparse.Namespace,
) -> Tuple[Optional[datetime.datetime], datetime.datetime]:
    """Parse start and end dates from arguments"""
    start_time = None
    if args.datestart:
        start_time = datetime.datetime.strptime(
            args.datestart, SHORT_DATE_FORMAT
        ).replace(hour=0, minute=0, second=0, microsecond=0)

    end_time = YESTERDAY.replace(hour=23, minute=59, second=59, microsecond=999999)
    if args.dateend:
        end_time = datetime.datetime.strptime(args.dateend, SHORT_DATE_FORMAT).replace(
            hour=23, minute=59, second=59, microsecond=999999
        )

    return start_time, end_time


def main() -> None:
    """Main export process - export Rocket.Chat history for all rooms"""
    args = parse_arguments()
    start_time, end_time = parse_dates(args)

    config = Config(args.configfile)
    logger = setup_logging(config.log_level)

    logger.info("=" * 60)
    logger.info("Starting Rocket.Chat history export")
    logger.info("Log level: %s", config.log_level)
    logger.info("Date range: %s to %s", start_time or "channel start", end_time)
    logger.info("=" * 60)

    if args.readonlystate:
        logger.info("Readonly mode: state will not be updated")

    # Initialize state and connection
    state_manager = StateManager(config.state_file, logger, readonly=args.readonlystate)
    room_state = state_manager.load()

    exporter = RocketChatExporter(config, logger)
    exporter.state_manager = state_manager
    exporter.connect()
    exporter.fetch_rooms(state_manager)

    # Export each room
    room_count = len([k for k in room_state.keys() if k != "_meta"])
    logger.info("Exporting %d rooms...", room_count)

    for channel_id, channel_data in room_state.items():
        if channel_id != "_meta":
            exporter.export_room(channel_id, channel_data, start_time, end_time)

    logger.info("=" * 60)
    logger.info("Export completed successfully")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
