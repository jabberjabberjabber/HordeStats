# Horde Stats Collector

Collects and analyzes queue length data by model from the AI Horde API, with categorization by model parameter size.

## Requirements

[Install UV first.](https://docs.astral.sh/uv/getting-started/installation/)

## Usage

### Collect Data

```bash
uv run hordestats.py collect [-i INTERVAL] [-d DURATION] [-o OUTPUT]
```

| Option | Default | Description |
|--------|---------|-------------|
| `-i, --interval` | 60 | Seconds between API queries |
| `-d, --duration` | 0 | Collection duration in minutes (0 = indefinite) |
| `-o, --output` | horde_queue_data.json | Output file path |

### Analyze Data

```bash
uv run hordestats.py analyze -f FILE [--json]
```

| Option | Description |
|--------|-------------|
| `-f, --file` | Input data file (required) |
| `--json` | Output analysis as JSON instead of text |

## Size Categories

| Category | Parameter Range |
|----------|-----------------|
| tiny | <6B |
| small | 6B - 20B |
| medium | 20B - 40B |
| large | 40B - 100B |
| huge | >100B |

## Examples

```bash
# Collect every 5 minutes for 2 hours
uv run hordestats.py collect -i 300 -d 120 -o data.json

# Collect indefinitely (Ctrl+C to stop)
uv run hordestats.py collect -i 60 -d 0

# Analyze collected data
uv run hordestats.py analyze -f data.json
```
