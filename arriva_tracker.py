#!/usr/bin/env python3
"""Show Arriva buses 154/156/157 on the Home Assistant map, via MQTT.

Every run (e.g. once a minute from cron) takes a snapshot of the live feed
(see arriva_positions.py), keeps the buses inside the Eindhoven -
Sint-Oedenrode corridor and publishes them to a fixed pool of MQTT
device_tracker entities (device_tracker.arriva_bus_1 .. _N), created through
MQTT discovery under one "Arriva" device.

- A bus keeps its slot while it stays in the corridor, so markers don't jump
  between entities. Free slots are marked unavailable and drop off the map.
- Each slot has the attributes line, direction, passed_son, dist_son_km,
  delay_min, last_stop, label (e.g. "156↓") and summary (one line of text).
- "Passed Son" is sticky per trip: set when the feed reports the Son stop of
  that direction as the last stop passed, or when the bus is clearly beyond
  the stop's position.
- The positions of the two Son stops are learned from the feed (position of
  buses right after they report that stop) and kept in the state file; they
  can be pinned with SON_SOUTHBOUND_LATLON / SON_NORTHBOUND_LATLON in the
  config file.
- Each slot's marker picture is a badge from /config/www/arriva (made by
  make_icons.py): line colour while approaching Son, grey once it passed.
  PICTURE_BASE (default http://192.168.1.20:8123/local/arriva) must be a full
  URL; set PICTURE_BASE= (empty) to use the arrow icons instead.
- Two text sensors, sensor.arriva_next_to_eindhoven and
  sensor.arriva_next_to_son, give the next bus that has not passed Son yet.

Config: KEY=VALUE lines in arriva_tracker.env next to this script (gitignored),
overridable by environment variables:
    MQTT_HOST=192.168.1.20
    MQTT_PORT=1883
    MQTT_USER=...
    MQTT_PASSWORD=...

Usage:
    pip install -r requirements.txt
    python arriva_tracker.py               # fetch + publish
    python arriva_tracker.py --dry-run     # fetch + print, no MQTT
    python arriva_tracker.py --clear       # mark all slots unavailable (end of day)
"""

import argparse
import json
import math
import os
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

from arriva_positions import DEFAULT_LINES, DEFAULT_MAX_AGE_S, corridor_buses

HERE = Path(__file__).resolve().parent
CONFIG_FILE = HERE / "arriva_tracker.env"
STATE_FILE = HERE / "arriva_tracker_state.json"

SLOT_COUNT = 8
DISCOVERY_PREFIX = "homeassistant"
BASE_TOPIC = "arriva"

# Son en Breugel platforms per direction (see STOP_NAMES in arriva_eta.py).
SON_STOP_BY_DIRECTION = {
    "to-eindhoven": "64150080",  # southbound platform
    "to-son": "64150090",        # northbound platform
}
CONFIG_KEY_BY_STOP = {
    "64150080": "SON_SOUTHBOUND_LATLON",
    "64150090": "SON_NORTHBOUND_LATLON",
}
STOP_LEARN_SAMPLES = 10   # average this many observations, then freeze
PASS_MARGIN_KM = 0.15     # beyond the stop by this much counts as passed
MOVE_MIN_KM = 0.15        # movement needed to trust the observed direction

ARROW = {"to-eindhoven": "↓", "to-son": "↑"}
DEST = {"to-eindhoven": "Eindhoven", "to-son": "Son"}
ICON = {
    "to-eindhoven": "mdi:arrow-down-bold-circle",
    "to-son": "mdi:arrow-up-bold-circle",
}
DEVICE = {
    "identifiers": ["arriva_tracker"],
    "name": "Arriva",
    "manufacturer": "arriva_monitor",
    "model": "Lines " + "/".join(DEFAULT_LINES),
}


# ---------------------------------------------------------------- helpers

def load_config():
    cfg = {}
    if CONFIG_FILE.exists():
        for line in CONFIG_FILE.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                cfg[k.strip()] = v.strip().strip('"').strip("'")
    for k in ("MQTT_HOST", "MQTT_PORT", "MQTT_USER", "MQTT_PASSWORD", "PICTURE_BASE",
              *CONFIG_KEY_BY_STOP.values()):
        if os.environ.get(k):
            cfg[k] = os.environ[k]
    return cfg


def load_state():
    try:
        state = json.loads(STATE_FILE.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        state = {}
    state.setdefault("slots", {})      # slot number (str) -> vehicle key
    state.setdefault("vehicles", {})   # vehicle key -> last seen info
    state.setdefault("stops", {})      # stop id -> {lat, lon, n}
    state.setdefault("icons", {})      # slot -> icon last sent in discovery
    return state


def save_state(state):
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1))
    tmp.replace(STATE_FILE)


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def vehicle_key(bus):
    if bus.get("vehicle_id") is not None:
        return f"v{bus['vehicle_id']}"
    return f"j{bus['line']}-{bus['journey_id']}"


def stop_position(stop_id, cfg, state):
    """Pinned position from config, else the learned one, else None."""
    pinned = cfg.get(CONFIG_KEY_BY_STOP[stop_id])
    if pinned:
        lat, lon = (float(x) for x in pinned.split(","))
        return lat, lon
    learned = state["stops"].get(stop_id)
    if learned:
        return learned["lat"], learned["lon"]
    return None


def learn_stops(buses, state):
    """Average bus positions right after they report a Son stop as last stop."""
    for bus in buses:
        stop = str(bus.get("last_stop_id") or "")
        if stop not in CONFIG_KEY_BY_STOP:
            continue
        prev = state["vehicles"].get(vehicle_key(bus))
        if not prev or str(prev.get("last_stop_id") or "") == stop:
            continue  # only the first report right after the stop is near it
        s = state["stops"].setdefault(stop, {"lat": 0.0, "lon": 0.0, "n": 0})
        if s["n"] >= STOP_LEARN_SAMPLES:
            continue
        n = s["n"]
        s["lat"] = (s["lat"] * n + bus["latitude"]) / (n + 1)
        s["lon"] = (s["lon"] * n + bus["longitude"]) / (n + 1)
        s["n"] = n + 1


# ---------------------------------------------------------------- core logic

def enrich(buses, cfg, state):
    """Add observed direction, passed_son and distance to each bus."""
    for bus in buses:
        key = vehicle_key(bus)
        prev = state["vehicles"].get(key)

        # Direction: journey parity, overridden by clear movement of the same trip.
        direction = bus["direction"]
        if prev and prev.get("journey_id") == bus["journey_id"]:
            moved = haversine_km(prev["lat"], prev["lon"], bus["latitude"], bus["longitude"])
            if moved >= MOVE_MIN_KM:
                direction = "to-son" if bus["latitude"] > prev["lat"] else "to-eindhoven"
            else:
                direction = prev.get("direction", direction)
        bus["direction"] = direction

        stop = SON_STOP_BY_DIRECTION[direction]
        other = next(s for s in CONFIG_KEY_BY_STOP if s != stop)
        # the two platforms are across the street: use the other until learned
        pos = stop_position(stop, cfg, state) or stop_position(other, cfg, state)
        passed = bool(prev and prev.get("journey_id") == bus["journey_id"]
                      and prev.get("direction") == direction and prev.get("passed"))
        if str(bus.get("last_stop_id") or "") == stop:
            passed = True
        dist = None
        if pos:
            dist = haversine_km(bus["latitude"], bus["longitude"], *pos)
            margin_deg = PASS_MARGIN_KM / 111.0
            if direction == "to-eindhoven" and bus["latitude"] < pos[0] - margin_deg:
                passed = True
            if direction == "to-son" and bus["latitude"] > pos[0] + margin_deg:
                passed = True
        bus["passed_son"] = passed
        bus["dist_son_km"] = round(dist, 1) if dist is not None else None
        bus["key"] = key
    return buses


def summary(bus):
    head = f"{bus['line']} {ARROW[bus['direction']]} {DEST[bus['direction']]}"
    d = bus["dist_son_km"]
    dist = f"{d:.1f}".replace(".", ",") + " km" if d is not None else None
    if bus["passed_son"]:
        where = "já passou Son" + (f" ({dist})" if dist else "")
    else:
        where = f"a {dist} de Son" if dist else "a caminho de Son"
    delay = bus.get("delay_seconds")
    late = f" · {round(delay / 60):+d} min" if delay is not None else ""
    return f"{head} · {where}{late}"


def assign_slots(buses, state, slot_count=SLOT_COUNT):
    """Keep known buses in their slot; give new buses the lowest free slot."""
    present = {b["key"]: b for b in buses}
    slots = {s: k for s, k in state["slots"].items() if k in present}
    taken = set(slots.values())
    # new buses: those approaching Son first, nearest first
    new = sorted((b for b in buses if b["key"] not in taken),
                 key=lambda b: (b["passed_son"], b["dist_son_km"] or 99))
    free = [str(i) for i in range(1, slot_count + 1) if str(i) not in slots]
    for bus, slot in zip(new, free):
        slots[slot] = bus["key"]
    dropped = len(new) - len(free)
    if dropped > 0:
        print(f"warning: {dropped} bus(es) without a free slot, "
              "raise SLOT_COUNT", file=sys.stderr)
    state["slots"] = slots
    return {slot: present[key] for slot, key in slots.items()}


def next_approaching(buses, direction):
    candidates = [b for b in buses
                  if b["direction"] == direction and not b["passed_son"]]
    candidates.sort(key=lambda b: b["dist_son_km"] if b["dist_son_km"] is not None else 99)
    return candidates[0] if candidates else None


def remember(buses, state, now):
    vehicles = {}
    for b in buses:
        vehicles[b["key"]] = {
            "lat": b["latitude"], "lon": b["longitude"],
            "journey_id": b["journey_id"], "direction": b["direction"],
            "passed": b["passed_son"], "last_stop_id": b.get("last_stop_id"),
            "seen": now.isoformat(),
        }
    state["vehicles"] = vehicles


# ---------------------------------------------------------------- MQTT

def picture_for(bus, cfg):
    """Marker badge in /config/www/arriva (see make_icons.py), or None."""
    # MQTT discovery only accepts a full URL for entity_picture, not /local/...
    base = cfg.get("PICTURE_BASE", "http://192.168.1.20:8123/local/arriva").rstrip("/")
    if not base or bus is None:
        return None
    state = "passed" if bus["passed_son"] else "next"
    return f"{base}/{bus['line']}_{bus['direction']}_{state}.svg"


def tracker_discovery(slot, icon, picture=None):
    uid = f"arriva_bus_{slot}"
    cfg = {
        "name": f"Bus {slot}",
        "unique_id": uid,
        "default_entity_id": f"device_tracker.{uid}",
        "json_attributes_topic": f"{BASE_TOPIC}/bus_{slot}/attributes",
        "availability_topic": f"{BASE_TOPIC}/bus_{slot}/availability",
        "icon": icon,
        "source_type": "gps",
        "device": DEVICE,
    }
    if picture:
        cfg["entity_picture"] = picture
    return f"{DISCOVERY_PREFIX}/device_tracker/{uid}/config", cfg


def sensor_discovery(direction):
    uid = f"arriva_next_{direction.replace('-', '_')}"
    return f"{DISCOVERY_PREFIX}/sensor/{uid}/config", {
        "name": f"Próximo para {DEST[direction]}",
        "unique_id": uid,
        "default_entity_id": f"sensor.{uid}",
        "state_topic": f"{BASE_TOPIC}/next_{direction}/state",
        "json_attributes_topic": f"{BASE_TOPIC}/next_{direction}/attributes",
        "icon": ICON[direction],
        "device": DEVICE,
    }


def build_messages(slot_buses, buses, state, now, cfg=None, slot_count=SLOT_COUNT):
    """Return [(topic, payload, retain)] for the whole snapshot."""
    msgs = []
    for direction in ("to-eindhoven", "to-son"):
        topic, sdisc = sensor_discovery(direction)
        msgs.append((topic, sdisc, True))
        nxt = next_approaching(buses, direction)
        msgs.append((sdisc["state_topic"], summary(nxt) if nxt else "nenhum ônibus", True))
        msgs.append((sdisc["json_attributes_topic"], attributes(nxt, now) if nxt else {}, True))

    for i in range(1, slot_count + 1):
        slot = str(i)
        bus = slot_buses.get(slot)
        # Discovery is resent only when the slot's icon/picture changes; a free
        # slot keeps its last look (it is unavailable and hidden anyway).
        prev = state["icons"].get(slot)
        if not isinstance(prev, list):  # state from the version without pictures
            prev = [prev or "mdi:bus", None]
        prev_icon, prev_pic = prev
        icon = ICON[bus["direction"]] if bus else prev_icon
        picture = picture_for(bus, cfg or {}) if bus else prev_pic
        if [icon, picture] != state["icons"].get(slot) or "discovery_v2" not in state:
            topic, disc = tracker_discovery(slot, icon, picture)
            msgs.append((topic, disc, True))
            state["icons"][slot] = [icon, picture]
        base = f"{BASE_TOPIC}/bus_{slot}"
        if bus:
            msgs.append((f"{base}/attributes", attributes(bus, now), True))
            msgs.append((f"{base}/availability", "online", True))
        else:
            msgs.append((f"{base}/availability", "offline", True))
    state["discovery_v2"] = now.isoformat()
    return msgs


def attributes(bus, now):
    delay = bus.get("delay_seconds")
    return {
        "latitude": bus["latitude"],
        "longitude": bus["longitude"],
        "gps_accuracy": 30,
        "line": bus["line"],
        "direction": bus["direction"],
        "passed_son": bus["passed_son"],
        "dist_son_km": bus["dist_son_km"],
        "delay_min": round(delay / 60) if delay is not None else None,
        "last_stop": bus.get("last_stop_id"),
        "label": f"{bus['line']}{ARROW[bus['direction']]}",
        "summary": summary(bus),
        "vehicle_id": bus.get("vehicle_id"),
        "journey_id": bus["journey_id"],
        "position_age_s": bus.get("age_seconds"),
        "updated": now.isoformat(timespec="seconds"),
    }


def publish(msgs, cfg):
    import paho.mqtt.client as mqtt

    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id="arriva_tracker")
    except AttributeError:  # paho-mqtt < 2.0
        client = mqtt.Client(client_id="arriva_tracker")
    if cfg.get("MQTT_USER"):
        client.username_pw_set(cfg["MQTT_USER"], cfg.get("MQTT_PASSWORD"))

    connected = threading.Event()
    result = {}

    def on_connect(client, userdata, flags, reason_code, properties=None):
        result["rc"] = reason_code
        connected.set()

    client.on_connect = on_connect
    host, port = cfg.get("MQTT_HOST", "192.168.1.20"), int(cfg.get("MQTT_PORT", 1883))
    client.connect(host, port, 30)
    client.loop_start()
    try:
        if not connected.wait(10):
            raise RuntimeError(f"no answer from MQTT broker {host}:{port}")
        rc = result["rc"]
        failed = rc.is_failure if hasattr(rc, "is_failure") else rc != 0
        if failed:
            raise RuntimeError(f"MQTT broker {host}:{port} refused the connection: {rc} "
                               "(check MQTT_USER / MQTT_PASSWORD)")
        infos = []
        for topic, payload, retain in msgs:
            if not isinstance(payload, str):
                payload = json.dumps(payload, ensure_ascii=False)
            infos.append(client.publish(topic, payload, qos=1, retain=retain))
        for info in infos:
            info.wait_for_publish(timeout=10)
    finally:
        client.loop_stop()
        client.disconnect()


# ---------------------------------------------------------------- main

def run(journeys, cfg, state, lines, max_age, now):
    buses = corridor_buses(journeys, lines, max_age, now=now)
    learn_stops(buses, state)
    enrich(buses, cfg, state)
    slot_buses = assign_slots(buses, state)
    msgs = build_messages(slot_buses, buses, state, now, cfg)
    remember(buses, state, now)
    return buses, slot_buses, msgs


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lines", nargs="+", default=DEFAULT_LINES)
    ap.add_argument("--max-age", type=int, default=DEFAULT_MAX_AGE_S)
    ap.add_argument("--dry-run", action="store_true", help="print instead of publishing")
    ap.add_argument("--clear", action="store_true",
                    help="mark all slots unavailable and exit")
    args = ap.parse_args()

    cfg = load_config()
    state = load_state()
    now = datetime.now(timezone.utc)

    if args.clear:
        msgs = [(f"{BASE_TOPIC}/bus_{i}/availability", "offline", True)
                for i in range(1, SLOT_COUNT + 1)]
        for d in ("to-eindhoven", "to-son"):
            msgs.append((f"{BASE_TOPIC}/next_{d}/state", "fora de horário", True))
        state["slots"], state["vehicles"] = {}, {}
    else:
        from arriva_lines import fetch_actual_journeys
        try:
            journeys = fetch_actual_journeys()
        except Exception as e:  # keep the last published positions
            print(f"feed error: {e!r}", file=sys.stderr)
            return 1
        buses, slot_buses, msgs = run(journeys, cfg, state, args.lines, args.max_age, now)
        for slot in sorted(slot_buses, key=int):
            print(f"slot {slot}: {summary(slot_buses[slot])}")
        if not buses:
            print("no buses in the corridor")

    if args.dry_run:
        for topic, payload, retain in msgs:
            print(topic, json.dumps(payload, ensure_ascii=False))
    else:
        try:
            publish(msgs, cfg)
        except Exception as e:
            print(f"MQTT error: {e!r}", file=sys.stderr)
            return 1
    save_state(state)
    return 0


if __name__ == "__main__":
    sys.exit(main())
