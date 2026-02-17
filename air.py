#!/usr/bin/env python3
"""
AirGradient Serial Monitor + Live Dashboard
Reads ESPHome serial output, parses PM & VOC data, saves CSV, serves live charts.
Usage: python3 air.py [--port /dev/tty.usbserial-110] [--baud 115200]
"""

import serial
import re
import csv
import json
import time
import threading
import argparse
import os
import webbrowser
from datetime import datetime
from http.server import HTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
import asyncio

# --- Config ---
DEFAULT_PORT = "/dev/tty.usbserial-110"
DEFAULT_BAUD = 115200
CSV_FILE = "airdata.csv"
WEB_PORT = 8888
DATA_FILE = "airdata_live.json"
EVENTS_FILE = "air_events.json"

# --- Regex patterns for ESPHome log ---
PM_PATTERN = re.compile(
    r"Got PM1\.0 Concentration:\s*([\d.]+)\s*µg/m\^3,\s*"
    r"PM2\.5 Concentration\s*([\d.]+)\s*µg/m\^3,\s*"
    r"PM10\.0 Concentration:\s*([\d.]+)\s*µg/m\^3"
)
VOC_PATTERN = re.compile(r"VOC index is:\s*([\d.]+)")
NOX_PATTERN = re.compile(r"NOx index is:\s*([\d.]+)")

# sensor:093 format (final values from ESPHome sensor component)
SENSOR_CO2_PATTERN = re.compile(r"'yao_sensor_co2':\s*Sending state\s*([\d.]+)")
SENSOR_VOC_PATTERN = re.compile(r"'yao_sensor_voc':\s*Sending state\s*([\d.]+)")
SENSOR_NOX_PATTERN = re.compile(r"'yao_sensor_nox':\s*Sending state\s*([\d.]+)")
# Also match SenseAir direct output
CO2_PATTERN = re.compile(r"SenseAir Received CO.*?=\s*([\d.]+)\s*ppm")

# Event detection thresholds (upward delta only)
EVENT_THRESHOLDS = {
    "co2": 50,
    "pm25": 10,
    "pm10": 20,
    "pm1": 5,
    "voc": 30,
    "nox": 20,
}

# Global data store
data_points = []
latest = {
    "pm1": None, "pm25": None, "pm10": None,
    "voc": None, "nox": None, "co2": None,
    "timestamp": None
}
lock = threading.Lock()
prev_point = None
events = []
events_lock = threading.Lock()


def load_events():
    """Load events from disk."""
    global events
    if os.path.exists(EVENTS_FILE):
        try:
            with open(EVENTS_FILE, "r") as f:
                events = json.load(f)
        except (json.JSONDecodeError, IOError):
            events = []


def save_events():
    """Persist events to disk."""
    with events_lock:
        with open(EVENTS_FILE, "w") as f:
            json.dump(events, f)


def detect_events(point):
    """Compare current point with previous, record upward spikes."""
    global prev_point
    if prev_point is None:
        prev_point = point
        return

    for key, threshold in EVENT_THRESHOLDS.items():
        curr = point.get(key)
        prev = prev_point.get(key)
        if curr is None or prev is None:
            continue
        delta = curr - prev
        if delta >= threshold:
            event = {
                "timestamp": point["timestamp"],
                "sensor": key,
                "delta": round(delta, 1),
                "note": None,
            }
            with events_lock:
                events.append(event)
            save_events()

    prev_point = point


def parse_line(line):
    """Parse a single serial line, update latest values."""
    changed = False

    m = PM_PATTERN.search(line)
    if m:
        latest["pm1"] = float(m.group(1))
        latest["pm25"] = float(m.group(2))
        latest["pm10"] = float(m.group(3))
        changed = True

    m = VOC_PATTERN.search(line)
    if m:
        latest["voc"] = float(m.group(1))
        changed = True

    m = NOX_PATTERN.search(line)
    if m:
        latest["nox"] = float(m.group(1))
        changed = True

    # sensor:093 format (these are the authoritative values)
    m = SENSOR_CO2_PATTERN.search(line)
    if m:
        latest["co2"] = float(m.group(1))
        changed = True

    m = SENSOR_VOC_PATTERN.search(line)
    if m:
        latest["voc"] = float(m.group(1))
        changed = True

    m = SENSOR_NOX_PATTERN.search(line)
    if m:
        latest["nox"] = float(m.group(1))
        changed = True

    # SenseAir direct output
    m = CO2_PATTERN.search(line)
    if m:
        latest["co2"] = float(m.group(1))
        changed = True

    if changed:
        latest["timestamp"] = datetime.now().isoformat()

    return changed


def push_live():
    """Push current latest to in-memory store for the web dashboard."""
    if latest["timestamp"] is None:
        return
    point = {**latest}
    with lock:
        data_points.append(point)
        # Keep bounded
        if len(data_points) > 2000:
            del data_points[:len(data_points) - 1500]
    # Detect events on every live push
    detect_events(point)


def save_csv():
    """Append current latest to CSV file."""
    if latest["timestamp"] is None:
        return
    point = {**latest}
    file_exists = os.path.exists(CSV_FILE)
    with open(CSV_FILE, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["timestamp", "pm1", "pm25", "pm10", "voc", "nox", "co2"])
        if not file_exists:
            writer.writeheader()
        writer.writerow(point)


def serial_reader(port, baud):
    """Read serial port continuously."""
    print(f"📡 Connecting to {port} at {baud} baud...")
    try:
        ser = serial.Serial(port, baud, timeout=1)
        print(f"✅ Connected! Reading data...")
        last_live = 0
        last_csv = 0
        while True:
            try:
                raw = ser.readline()
                if not raw:
                    continue
                line = raw.decode("utf-8", errors="ignore").strip()
                if not line:
                    continue

                changed = parse_line(line)
                now = time.time()

                # Push to web dashboard every 5 seconds
                if changed and (now - last_live) >= 5.0:
                    push_live()
                    last_live = now

                # Save to CSV every 5 minutes
                if changed and (now - last_csv) >= 300.0:
                    save_csv()
                    last_csv = now
                    ts = latest["timestamp"].split("T")[1][:8]
                    print(f"  [{ts}] PM1={latest['pm1']} PM2.5={latest['pm25']} PM10={latest['pm10']} VOC={latest['voc']} NOx={latest['nox']} CO2={latest['co2']}")

            except Exception as e:
                print(f"⚠️  Read error: {e}")
                time.sleep(0.1)
    except serial.SerialException as e:
        print(f"❌ Cannot open {port}: {e}")
        print(f"   Make sure 'screen' is not still connected (run: screen -X quit)")
        return


# Time window in seconds for each interval view
WINDOW_SECONDS = {
    "5m": 300,
    "1h": 3600,
    "1d": 86400,
    "1w": 604800,
}


def load_csv_data():
    """Load all data points from CSV file."""
    if not os.path.exists(CSV_FILE):
        return []
    rows = []
    with open(CSV_FILE, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            point = {"timestamp": row["timestamp"]}
            for key in ("pm1", "pm25", "pm10", "voc", "nox", "co2"):
                val = row.get(key, "")
                point[key] = float(val) if val != "" else None
            rows.append(point)
    return rows


def filter_by_window(points, window_sec):
    """Return points within the last window_sec seconds."""
    if not points:
        return []
    now = datetime.now()
    result = []
    for p in points:
        try:
            ts = datetime.fromisoformat(p["timestamp"])
        except (ValueError, TypeError):
            continue
        if (now - ts).total_seconds() <= window_sec:
            result.append(p)
    return result


def _age(point, now):
    """Return age of a data point in seconds."""
    try:
        ts = datetime.fromisoformat(point["timestamp"])
        return (now - ts).total_seconds()
    except (ValueError, TypeError, KeyError):
        return float("inf")


class DashboardHandler(SimpleHTTPRequestHandler):
    """Serve dashboard files and data API."""

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/data":
            params = parse_qs(parsed.query)
            interval = params.get("interval", ["5m"])[0]
            window_sec = WINDOW_SECONDS.get(interval, 300)

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()

            if interval in ("5m", "1h"):
                # Use in-memory data (5-second resolution)
                with lock:
                    raw = list(data_points)
                result = filter_by_window(raw, window_sec)
            else:
                # Use CSV data for longer ranges (5-minute resolution)
                raw = load_csv_data()
                result = filter_by_window(raw, window_sec)

            self.wfile.write(json.dumps(result).encode())

        elif parsed.path == "/api/events":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            with events_lock:
                self.wfile.write(json.dumps(events).encode())

        elif parsed.path == "/" or parsed.path == "/index.html":
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            with open("dashboard.html", "rb") as f:
                self.wfile.write(f.read())
        else:
            super().do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/events/note":
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            ts = body.get("timestamp")
            note = body.get("note", "")

            updated = False
            with events_lock:
                for ev in events:
                    if ev["timestamp"] == ts:
                        ev["note"] = note if note else None
                        updated = True
            if updated:
                save_events()

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(json.dumps({"ok": updated}).encode())

        elif parsed.path == "/api/clear":
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length)) if length else {}
            keep = body.get("keep", "1d")  # "1h", "1d", "1w", "none"

            keep_seconds = {
                "1h": 3600, "1d": 86400, "1w": 604800, "none": 0,
            }
            window = keep_seconds.get(keep, 86400)
            now = datetime.now()
            removed_csv = 0
            removed_mem = 0
            removed_ev = 0

            # Clear CSV
            if os.path.exists(CSV_FILE):
                rows = load_csv_data()
                before = len(rows)
                if window == 0:
                    kept = []
                else:
                    kept = [r for r in rows if _age(r, now) <= window]
                removed_csv = before - len(kept)
                with open(CSV_FILE, "w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=["timestamp", "pm1", "pm25", "pm10", "voc", "nox", "co2"])
                    writer.writeheader()
                    for r in kept:
                        writer.writerow(r)

            # Clear in-memory
            with lock:
                before = len(data_points)
                if window == 0:
                    data_points.clear()
                else:
                    data_points[:] = [p for p in data_points if _age(p, now) <= window]
                removed_mem = before - len(data_points)

            # Clear events
            with events_lock:
                before = len(events)
                if window == 0:
                    events.clear()
                else:
                    events[:] = [e for e in events if _age(e, now) <= window]
                removed_ev = before - len(events)
            save_events()

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            result = {
                "removed_csv": removed_csv,
                "removed_mem": removed_mem,
                "removed_events": removed_ev,
            }
            self.wfile.write(json.dumps(result).encode())

        else:
            self.send_response(404)
            self.end_headers()

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def log_message(self, format, *args):
        pass  # Suppress HTTP logs


def start_web_server():
    """Start the dashboard web server."""
    server = HTTPServer(("0.0.0.0", WEB_PORT), DashboardHandler)
    print(f"📊 Dashboard: http://localhost:{WEB_PORT}")
    server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description="AirGradient Serial Monitor + Dashboard")
    parser.add_argument("--port", default=DEFAULT_PORT, help=f"Serial port (default: {DEFAULT_PORT})")
    parser.add_argument("--baud", type=int, default=DEFAULT_BAUD, help=f"Baud rate (default: {DEFAULT_BAUD})")
    args = parser.parse_args()

    # Load persisted events
    load_events()
    print(f"📌 Loaded {len(events)} events from {EVENTS_FILE}")

    # Start web server in background
    web_thread = threading.Thread(target=start_web_server, daemon=True)
    web_thread.start()

    # Open browser
    time.sleep(0.5)
    webbrowser.open(f"http://localhost:{WEB_PORT}")

    print(f"\n{'='*50}")
    print(f"  AirGradient Monitor")
    print(f"  Serial: {args.port}")
    print(f"  Dashboard: http://localhost:{WEB_PORT}")
    print(f"  CSV: {CSV_FILE}")
    print(f"  Press Ctrl+C to stop")
    print(f"{'='*50}\n")

    # Start serial reader (blocks)
    try:
        serial_reader(args.port, args.baud)
    except KeyboardInterrupt:
        print(f"\n\n🛑 Stopped. Data saved to {CSV_FILE} ({len(data_points)} points)")


if __name__ == "__main__":
    main()
