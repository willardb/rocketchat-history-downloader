# Rocket.Chat History Downloader

A Python tool to export and download Rocket.Chat message history. Downloads raw JSON channel history for all joined channels, private groups, and direct messages with intelligent state management for incremental updates.

**Key Features:**

- 📥 Downloads all accessible message history (channels, groups, DMs)
- 💾 Saves one JSON file per channel per day
- 🔄 Resumable downloads with automatic state tracking
- 📅 Supports date range filtering
- 🔐 Token or password authentication
- 📊 Configurable logging levels

## Quick Start

### Prerequisites

- **Python 3.5+** (3.7+ recommended)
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
   pipenv install
   ```

3. **Create output directory:**

   ```bash
   mkdir history-files
   ```

4. **Configure settings:**
   ```bash
   cp settings.cfg.EXAMPLE settings.cfg
   # Edit settings.cfg with your credentials and preferences
   ```

## Configuration

Edit `settings.cfg` with your Rocket.Chat server details and preferences:

```ini
[files]
history_output_dir = ./history-files/
history_statefile = rocketchat-history-statefile.pkl

[rc-api]
# Authentication: Provide EITHER (user_id + auth_token) OR (user + pass)
# Token-based authentication (recommended):
user_id = your_user_id_here
auth_token = your_auth_token_here

# OR username/password authentication:
# user = username_goes_here
# pass = pwd_goes_here

server = https://your.rocket.chat.server
max_msg_count_per_day = 99999
pause_seconds = 1

[logging]
# Console log level: DEBUG, INFO, WARNING, ERROR, CRITICAL
# (File logging is always DEBUG)
level = INFO
```

### Authentication Methods

**Option 1: Token Authentication (Recommended)**

Token-based authentication is more secure and doesn't require storing passwords.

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

> **Note:** The application will automatically use token authentication if available, falling back to username/password if not. At least one authentication method must be configured.

## Usage

### Basic Usage

Download all new history for all accessible channels, groups, and DMs:

```bash
pipenv run python export_history.py settings.cfg
```

This will:

- Connect to your Rocket.Chat server
- Download any messages not previously saved
- Update the state file to track progress
- Save JSON files as `YYYY-MM-DD-channelname.json`

### Advanced Options

**Download specific date range:**

```bash
pipenv run python export_history.py -s 2024-01-01 -e 2024-12-31 settings.cfg
```

**One-time download without updating state** (useful for backups):

```bash
pipenv run python export_history.py -s 2024-01-01 -e 2024-12-31 -r settings.cfg
```

**Command-line options:**

- `-s, --datestart` - Start date (format: YYYY-MM-DD)
- `-e, --dateend` - End date (format: YYYY-MM-DD)
- `-r, --readonlystate` - Don't update the state file

### Resumable Downloads

The downloader automatically saves progress after each day's messages. If interrupted:

1. Simply run the command again
2. It will resume from the last completed day
3. No duplicate downloads or re-processing

State is stored in the file specified by `history_statefile` in your config.

## Logging

Configure logging verbosity in `settings.cfg`:

```ini
[logging]
level = INFO  # DEBUG, INFO, WARNING, ERROR, or CRITICAL
```

**Log Levels:**
| Level | Description | Use When |
|-------|-------------|----------|
| `DEBUG` | Detailed diagnostic information | Troubleshooting issues |
| `INFO` | General progress updates (default) | Normal operation |
| `WARNING` | Unexpected but handled situations | Monitoring for issues |
| `ERROR` | Operation failures | Identifying problems |
| `CRITICAL` | Severe errors | Critical failures |

**Output:**

- **Console:** Displays messages at the configured level
- **export_history.log:** Always captures DEBUG-level details for troubleshooting

## Output Format

Downloaded messages are saved as JSON files with the naming convention:

```
YYYY-MM-DD-channelname.json
```

Example:

```
2024-10-01-general.json
2024-10-01-direct-username.json
2024-10-02-project-team.json
```

Each file contains the raw JSON response from the Rocket.Chat API for that channel/day.

## Troubleshooting

**Authentication fails:**

- Verify your credentials are correct
- Check that your Rocket.Chat server has API access enabled
- For token auth, ensure tokens haven't expired

**Missing messages:**

- Check that your account has access to the channels
- Verify the date range includes the message dates
- Review `export_history.log` for errors

**State file issues:**

- Delete `rocketchat-history-statefile.pkl` to start fresh
- Use `-r` flag to test without modifying state

## Testing

Run the test suite:

```bash
export PATH="/Users/russ.brennan/Library/Python/3.7/bin:$PATH"
pipenv run pytest test_export_history.py -v
```

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Acknowledgments

- Uses [rocketchat_API](https://github.com/jadolg/rocketchat_API) Python wrapper
- Built for [Rocket.Chat](https://rocket.chat/) message history export
