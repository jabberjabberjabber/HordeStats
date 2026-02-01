#!/usr/bin/env python3
"""
Horde Queue Monitor - Collects and analyzes queue length data by model from the AI Horde API.

Features:
- Query the Horde API at configurable intervals
- Collect queue length data by model
- Save data to JSON format
- Parse collected data and output metrics/analyses
- Categorize models by parameter size
"""

import argparse
import json
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from statistics import mean, median, stdev
from typing import Optional

try:
    import requests
except ImportError:
    print("Error: 'requests' library is required. Install with: pip install requests")
    sys.exit(1)


API_BASE_URL = "https://aihorde.net/api/v2"
MODELS_ENDPOINT = f"{API_BASE_URL}/status/models"

# Size categories in billions of parameters
SIZE_CATEGORIES = {
    "tiny": (0, 6),        # <6B
    "small": (6, 20),      # 6B to 20B
    "medium": (20, 40),    # 20B to 40B
    "large": (40, 100),    # 40B to 100B
    "huge": (100, float("inf")),  # >100B
}


def extract_model_size(model_name: str) -> Optional[float]:
    """
    Extract the parameter size in billions from a model name.

    Handles patterns like:
    - "7B", "7b", "7.5B"
    - "70B", "70b"
    - "1.5B"
    - "405B"

    Returns None if no size pattern is found.
    """
    # Pattern to match size indicators like 7B, 7.5B, 70B, etc.
    patterns = [
        r"(\d+\.?\d*)b(?:\b|[-_])",  # Matches "7b", "7.5b", "70b" etc (case insensitive handled below)
        r"(\d+\.?\d*)B(?:\b|[-_])",  # Matches "7B", "7.5B", "70B" etc
        r"-(\d+\.?\d*)b",             # Matches "-7b" pattern
        r"_(\d+\.?\d*)b",             # Matches "_7b" pattern
    ]

    for pattern in patterns:
        match = re.search(pattern, model_name, re.IGNORECASE)
        if match:
            try:
                return float(match.group(1))
            except ValueError:
                continue

    return None


def categorize_model(model_name: str) -> str:
    """Categorize a model by its parameter size."""
    size = extract_model_size(model_name)

    if size is None:
        return "unknown"

    for category, (min_size, max_size) in SIZE_CATEGORIES.items():
        if min_size <= size < max_size:
            return category

    return "unknown"


def fetch_models_data() -> Optional[list]:
    """Fetch model queue data from the Horde API."""
    try:
        response = requests.get(
            MODELS_ENDPOINT,
            params={"type": "text", "model_state": "all"},
            timeout=30
        )
        response.raise_for_status()
        return response.json()
    except requests.RequestException as e:
        print(f"Error fetching data: {e}")
        return None


def collect_queue_data(interval: int, duration: int, output_file: Path) -> None:
    """
    Collect queue data at specified intervals for the given duration.

    Args:
        interval: Time between queries in seconds
        duration: Total collection duration in minutes (0 for indefinite)
        output_file: Path to save the collected data
    """
    data_records = []

    # Load existing data if file exists
    if output_file.exists():
        try:
            with open(output_file, "r") as f:
                existing_data = json.load(f)
                if isinstance(existing_data, list):
                    data_records = existing_data
                    print(f"Loaded {len(data_records)} existing records from {output_file}")
        except (json.JSONDecodeError, IOError) as e:
            print(f"Warning: Could not load existing data: {e}")

    start_time = datetime.now()
    end_time = start_time + timedelta(minutes=duration) if duration > 0 else None

    print(f"Starting data collection at {start_time.isoformat()}")
    print(f"Interval: {interval} seconds")
    if end_time:
        print(f"Duration: {duration} minutes (until {end_time.isoformat()})")
    else:
        print("Duration: Indefinite (press Ctrl+C to stop)")
    print(f"Output file: {output_file}")
    print("-" * 60)

    try:
        while True:
            if end_time and datetime.now() >= end_time:
                print("\nDuration reached. Stopping collection.")
                break

            models_data = fetch_models_data()

            if models_data:
                timestamp = datetime.now().isoformat()
                record = {
                    "timestamp": timestamp,
                    "models": []
                }

                total_queued = 0
                for model in models_data:
                    model_record = {
                        "name": model.get("name", "unknown"),
                        "queued": model.get("queued", 0),
                        "jobs": model.get("jobs", 0),
                        "eta": model.get("eta", 0),
                        "count": model.get("count", 0),  # worker count
                        "performance": model.get("performance", "0"),
                        "size_category": categorize_model(model.get("name", "")),
                        "size_b": extract_model_size(model.get("name", ""))
                    }
                    record["models"].append(model_record)
                    total_queued += model.get("queued", 0)

                data_records.append(record)

                # Save after each collection
                with open(output_file, "w") as f:
                    json.dump(data_records, f, indent=2)

                print(f"[{timestamp}] Collected data for {len(models_data)} models, "
                      f"total queued: {total_queued}")
            else:
                print(f"[{datetime.now().isoformat()}] Failed to fetch data")

            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n\nCollection interrupted by user.")

    print(f"\nCollection complete. Total records: {len(data_records)}")
    print(f"Data saved to: {output_file}")


def analyze_data(input_file: Path, output_format: str = "text") -> None:
    """
    Analyze collected queue data and output metrics.

    Args:
        input_file: Path to the JSON data file
        output_format: Output format ("text" or "json")
    """
    if not input_file.exists():
        print(f"Error: File not found: {input_file}")
        sys.exit(1)

    with open(input_file, "r") as f:
        data_records = json.load(f)

    if not data_records:
        print("No data records found in file.")
        return

    # Aggregate data by model
    model_stats = defaultdict(lambda: {
        "queued_values": [],
        "jobs_values": [],
        "eta_values": [],
        "worker_counts": [],
        "size_category": "unknown",
        "size_b": None
    })

    # Category aggregates
    category_stats = defaultdict(lambda: {
        "models": set(),
        "total_queued_values": [],
        "total_jobs_values": []
    })

    # Time series data
    timestamps = []
    total_queued_over_time = []
    category_queued_over_time = defaultdict(list)

    for record in data_records:
        timestamp = record.get("timestamp", "")
        timestamps.append(timestamp)

        record_total_queued = 0
        category_totals = defaultdict(int)

        for model in record.get("models", []):
            name = model.get("name", "unknown")
            queued = model.get("queued", 0)
            jobs = model.get("jobs", 0)
            eta = model.get("eta", 0)
            count = model.get("count", 0)
            size_category = model.get("size_category", categorize_model(name))
            size_b = model.get("size_b", extract_model_size(name))

            model_stats[name]["queued_values"].append(queued)
            model_stats[name]["jobs_values"].append(jobs)
            model_stats[name]["eta_values"].append(eta)
            model_stats[name]["worker_counts"].append(count)
            model_stats[name]["size_category"] = size_category
            model_stats[name]["size_b"] = size_b

            category_stats[size_category]["models"].add(name)
            category_totals[size_category] += queued
            record_total_queued += queued

        total_queued_over_time.append(record_total_queued)
        for cat in SIZE_CATEGORIES.keys():
            category_queued_over_time[cat].append(category_totals.get(cat, 0))
        category_queued_over_time["unknown"].append(category_totals.get("unknown", 0))

    # Calculate statistics
    analysis = {
        "summary": {
            "total_records": len(data_records),
            "time_range": {
                "start": timestamps[0] if timestamps else None,
                "end": timestamps[-1] if timestamps else None
            },
            "unique_models": len(model_stats),
            "total_queue": {
                "mean": round(mean(total_queued_over_time), 2) if total_queued_over_time else 0,
                "median": round(median(total_queued_over_time), 2) if total_queued_over_time else 0,
                "min": min(total_queued_over_time) if total_queued_over_time else 0,
                "max": max(total_queued_over_time) if total_queued_over_time else 0,
                "stdev": round(stdev(total_queued_over_time), 2) if len(total_queued_over_time) > 1 else 0
            }
        },
        "by_category": {},
        "by_model": {},
        "top_models_by_queue": []
    }

    # Category statistics
    for category in list(SIZE_CATEGORIES.keys()) + ["unknown"]:
        cat_data = category_queued_over_time.get(category, [])
        models_in_cat = category_stats[category]["models"]

        if cat_data and any(v > 0 for v in cat_data):
            analysis["by_category"][category] = {
                "model_count": len(models_in_cat),
                "queue_stats": {
                    "mean": round(mean(cat_data), 2),
                    "median": round(median(cat_data), 2),
                    "min": min(cat_data),
                    "max": max(cat_data),
                    "stdev": round(stdev(cat_data), 2) if len(cat_data) > 1 else 0
                },
                "models": sorted(list(models_in_cat))
            }

    # Per-model statistics
    for name, stats in model_stats.items():
        queued = stats["queued_values"]
        if queued and any(v > 0 for v in queued):
            analysis["by_model"][name] = {
                "size_category": stats["size_category"],
                "size_b": stats["size_b"],
                "queue_stats": {
                    "mean": round(mean(queued), 2),
                    "median": round(median(queued), 2),
                    "min": min(queued),
                    "max": max(queued),
                    "stdev": round(stdev(queued), 2) if len(queued) > 1 else 0
                },
                "avg_workers": round(mean(stats["worker_counts"]), 2) if stats["worker_counts"] else 0,
                "avg_eta": round(mean(stats["eta_values"]), 2) if stats["eta_values"] else 0
            }

    # Top models by average queue
    top_models = sorted(
        [(name, mean(stats["queued_values"])) for name, stats in model_stats.items() if stats["queued_values"]],
        key=lambda x: x[1],
        reverse=True
    )[:20]

    analysis["top_models_by_queue"] = [
        {"name": name, "avg_queued": round(avg, 2), "category": model_stats[name]["size_category"]}
        for name, avg in top_models
    ]

    # Output results
    if output_format == "json":
        print(json.dumps(analysis, indent=2))
    else:
        print_text_analysis(analysis)


def print_text_analysis(analysis: dict) -> None:
    """Print analysis in human-readable text format."""
    print("=" * 70)
    print("HORDE QUEUE DATA ANALYSIS")
    print("=" * 70)

    summary = analysis["summary"]
    print(f"\nData Collection Summary:")
    print(f"  Total Records: {summary['total_records']}")
    print(f"  Time Range: {summary['time_range']['start']} to {summary['time_range']['end']}")
    print(f"  Unique Models: {summary['unique_models']}")

    print(f"\nOverall Queue Statistics:")
    tq = summary["total_queue"]
    print(f"  Mean:   {tq['mean']}")
    print(f"  Median: {tq['median']}")
    print(f"  Min:    {tq['min']}")
    print(f"  Max:    {tq['max']}")
    print(f"  StdDev: {tq['stdev']}")

    print("\n" + "=" * 70)
    print("QUEUE STATISTICS BY SIZE CATEGORY")
    print("=" * 70)

    category_order = ["tiny", "small", "medium", "large", "huge", "unknown"]
    category_labels = {
        "tiny": "Tiny (<6B)",
        "small": "Small (6B-20B)",
        "medium": "Medium (20B-40B)",
        "large": "Large (40B-100B)",
        "huge": "Huge (>100B)",
        "unknown": "Unknown Size"
    }

    for category in category_order:
        if category in analysis["by_category"]:
            cat_data = analysis["by_category"][category]
            qs = cat_data["queue_stats"]
            print(f"\n{category_labels[category]}:")
            print(f"  Models in category: {cat_data['model_count']}")
            print(f"  Queue - Mean: {qs['mean']}, Median: {qs['median']}, "
                  f"Min: {qs['min']}, Max: {qs['max']}, StdDev: {qs['stdev']}")

    print("\n" + "=" * 70)
    print("TOP 20 MODELS BY AVERAGE QUEUE LENGTH")
    print("=" * 70)

    for i, model in enumerate(analysis["top_models_by_queue"], 1):
        print(f"  {i:2}. [{model['category']:8}] {model['name']}: {model['avg_queued']}")

    print("\n" + "=" * 70)
    print("DETAILED MODEL STATISTICS")
    print("=" * 70)

    # Group by category
    for category in category_order:
        models_in_cat = [
            (name, data) for name, data in analysis["by_model"].items()
            if data["size_category"] == category
        ]

        if models_in_cat:
            print(f"\n{category_labels[category]}:")
            print("-" * 60)

            # Sort by mean queue descending
            models_in_cat.sort(key=lambda x: x[1]["queue_stats"]["mean"], reverse=True)

            for name, data in models_in_cat:
                qs = data["queue_stats"]
                size_str = f"{data['size_b']}B" if data['size_b'] else "?"
                print(f"  {name} ({size_str}):")
                print(f"    Queue - Mean: {qs['mean']}, Median: {qs['median']}, "
                      f"Max: {qs['max']}")
                print(f"    Avg Workers: {data['avg_workers']}, Avg ETA: {data['avg_eta']}s")


def main():
    parser = argparse.ArgumentParser(
        description="Horde Stats Collector - Collect and analyze queue data from AI Horde API",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Collect data every 60 seconds for 30 minutes
  uv run hordestats.py collect -i 60 -d 30 -o queue_data.json

  # Collect data indefinitely every 5 minutes
  uv run hordestats.py collect -i 300 -d 0 -o queue_data.json

  # Analyze collected data
  uv run hordestats.py analyze -f queue_data.json

  # Output analysis as JSON
  uv run hordestats.py analyze -f queue_data.json --json

Size Categories:
  tiny   : <6B parameters
  small  : 6B to 20B parameters
  medium : 20B to 40B parameters
  large  : 40B to 100B parameters
  huge   : >100B parameters
        """
    )

    subparsers = parser.add_subparsers(dest="command", help="Command to run")

    # Collect command
    collect_parser = subparsers.add_parser("collect", help="Collect queue data from the API")
    collect_parser.add_argument(
        "-i", "--interval",
        type=int,
        default=60,
        help="Interval between queries in seconds (default: 60)"
    )
    collect_parser.add_argument(
        "-d", "--duration",
        type=int,
        default=0,
        help="Collection duration in minutes (0 for indefinite, default: 0)"
    )
    collect_parser.add_argument(
        "-o", "--output",
        type=str,
        default="horde_queue_data.json",
        help="Output file path (default: horde_queue_data.json)"
    )

    # Analyze command
    analyze_parser = subparsers.add_parser("analyze", help="Analyze collected data")
    analyze_parser.add_argument(
        "-f", "--file",
        type=str,
        required=True,
        help="Input data file to analyze"
    )
    analyze_parser.add_argument(
        "--json",
        action="store_true",
        help="Output analysis in JSON format"
    )

    args = parser.parse_args()

    if args.command == "collect":
        collect_queue_data(
            interval=args.interval,
            duration=args.duration,
            output_file=Path(args.output)
        )
    elif args.command == "analyze":
        analyze_data(
            input_file=Path(args.file),
            output_format="json" if args.json else "text"
        )
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
