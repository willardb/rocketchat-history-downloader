# Rocket.Chat History Downloader

A Python tool that downloads the raw message history of all your joined Rocket.Chat channels, private groups, and direct messages.

**Key Features:**

- Saves one gzipped JSON Lines (`.jsonl.gz`) file per room per day
- Resumes after an interruption and only downloads new days
- Filters by date range and by room
- Retries temporary network errors and rate limits
- Supports token or password authentication

## Quick Start

### Prerequisites

- **Python 3.10+**
- **[Pipenv](https://github.com/pypa/pipenv)** for dependency management
- **Rocket.Chat account** with API access

### Installation

1. **Clone the repository:**

   ```bash
   git clone https://github.com/xEtherealx/rocketchat-history-downloader.git
   cd rocketchat-history-downloader
   ```

2. **Install dependencies:**

   ```bash
   pipenv sync
   ```

3. **Configure settings:**

   ```bash
   cp settings.cfg.EXAMPLE settings.cfg
   # Edit settings.cfg with your credentials and preferences
   ```

The program creates the output directory if it does not exist.

## Configuration

Edit `settings.cfg` with your Rocket.Chat server details and preferences:

```ini
[files]
history_output_dir = ./history-files/
history_statefile = rocketchat-history-state.json

[rc-api]
# Authentication: Provide EITHER (user_id + auth_token) OR (user + pass)
# Token-based authentication (recommended):
user_id = your_user_id_here
auth_token = your_auth_token_here

# OR username/password authentication (write a literal % as %%):
# user = username_goes_here
# pass = pwd_goes_here

server = https://your.rocket.chat.server
# Seconds to wait after each request
pause_seconds = 1
# Messages per request. A higher value needs fewer requests.
page_size = 100

[logging]
# Console log level: DEBUG, INFO, WARNING, ERROR, CRITICAL
# (File logging is always DEBUG)
level = INFO
```

Write comments on their own line. A comment after a value becomes part of the value.

### Authentication Methods

**Option 1: Token Authentication (Recommended)**

Token-based authentication doesn't require storing your password.

1. Log into Rocket.Chat in your browser
2. Open Developer Tools (F12)
3. Go to Console tab
4. Run these commands:
   ```javascript
   Meteor.userId(); // Copy this as user_id
   Meteor._localStorage.getItem("Meteor.loginToken"); // Copy this as auth_token
   ```
5. Add to `settings.cfg`:
   ```ini
   user_id = xyz123abc...
   auth_token = abc123xyz...
   ```

**Option 2: Username/Password Authentication**

```ini
user = your_username
pass = your_password
```

> **Note:** If both methods are configured, the program uses the token.

## Usage

Download all new history, up to the end of yesterday (UTC):

```bash
pipenv run python export_history.py settings.cfg
```

More examples:

```bash
# See which rooms you can export
pipenv run python export_history.py --list-rooms settings.cfg

# See which days an export would cover, without downloading messages
pipenv run python export_history.py --dry-run settings.cfg

# Export a date range
pipenv run python export_history.py -s 2024-01-01 -e 2024-12-31 settings.cfg

# Export some rooms (quote the wildcard)
pipenv run python export_history.py --room "team-*" --exclude team-random settings.cfg
```

**Command-line options:**

- `-s, --datestart` - First day to export (YYYY-MM-DD, UTC). Ignores saved progress and does not change it.
- `-e, --dateend` - Last day to export (YYYY-MM-DD, UTC). Default: yesterday.
- `-r, --readonlystate` - Don't create or update the state file
- `--room` - Only export rooms with this name or ID. Repeatable, `*` is a wildcard.
- `--exclude` - Skip rooms with this name or ID. Repeatable, `*` is a wildcard.
- `--list-rooms` - List rooms and exit
- `--dry-run` - Show the days to export for each room and exit

**Exit codes:** `0` for success, `1` if the export stopped or any room failed, `2` for invalid arguments, and `130` if interrupted.

### Resumable Downloads

The program fetches each room in windows of 1 to 365 days and saves progress after each window. The window grows for quiet rooms and shrinks for busy rooms.

- If a run is interrupted, run the same command again. It resumes after the last saved window.
- If one room fails, the other rooms still export. The next run tries the failed room again.
- A day that is not over yet in UTC is never marked as saved. The next run exports it again.
- Edits and deletions in days that are already saved are not picked up. Use `-s` to export those days again.

### Upgrading from an Older Version

- **State file:** The first run converts the old pickle state file to JSON and keeps the original with a `.bak` suffix. Keep your current `history_statefile` value. If you change the name in the config, rename the file too, or the program exports everything again.
- **Filenames and format:** New files include the room ID and use gzipped JSON Lines (`.jsonl.gz`), with one raw message per line. Existing `.json` files keep their names, and exporting an old day again writes a `.jsonl.gz` file alongside it.
- **Config:** `max_msg_count_per_day` is no longer used. The program always fetches every message.

## Logging

- **Console:** Shows messages at the `level` from `settings.cfg`
- **export_history.log:** Always includes `DEBUG` details, including room IDs

## Output Format

```
YYYY-MM-DD-roomname-roomid.jsonl.gz
```

Example:

```
2024-10-01-general-GENERAL.jsonl.gz
2024-10-01-direct-alice-x7Kq2mPfWb9RtYc4L.jsonl.gz
```

- Days are UTC days.
- Characters that are not safe in filenames become `_`.
- Direct messages use the usernames of the other members.
- Each file is gzip-compressed JSON Lines (UTF-8), containing one raw message object from the API per line, newest first.

## Troubleshooting

**Authentication fails:**

- Verify your credentials are correct
- Check that your Rocket.Chat server has API access enabled
- For token auth, ensure tokens haven't expired

**Missing messages:**

- Check that your account has access to the room with `--list-rooms`
- Verify the date range includes the message dates in UTC
- Review `export_history.log` for errors

**The export is slow:**

- Increase `page_size`
- Reduce `pause_seconds` if your server does not rate limit you

**State file issues:**

- Delete the state file to export everything again
- Use `-r` to test without modifying state

## Testing

```bash
pipenv sync --dev
pipenv run pytest
```

The tests use a fake server and need no Rocket.Chat account.

## License

This project is licensed under the GNU General Public License v3. See the LICENSE file for details.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Acknowledgments

- Uses [rocketchat_API](https://github.com/jadolg/rocketchat_API) Python wrapper
- Built for [Rocket.Chat](https://rocket.chat/) message history export
