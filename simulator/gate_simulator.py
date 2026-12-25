"""
HFZ Live Gate Simulator (fictional data)
Sends fake truck events from 4 HFZ gates to a Microsoft Fabric Eventstream
(custom endpoint, Event Hub protocol).

Usage:
  python gate_simulator.py --dry-run      # print events only, send nothing
  python gate_simulator.py                # send events to Fabric
  python gate_simulator.py --to-file ../lakehouse_data/Files/landing --backfill-hours 24 --chaos 0.05
                                          # write JSON-lines files for the lakehouse (no Fabric needed)
"""
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

# Use the Windows certificate store (works with PKFZ TLS inspection, keeps TLS checks ON)
try:
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

from dotenv import load_dotenv

GATES = [
    {"gate_id": "G1", "gate_name": "Main Gate",        "lat": 2.9312, "lon": 101.2905},
    {"gate_id": "G2", "gate_name": "North Cargo Gate", "lat": 2.9441, "lon": 101.2987},
    {"gate_id": "G3", "gate_name": "South Port Gate",  "lat": 2.9187, "lon": 101.3051},
    {"gate_id": "G4", "gate_name": "Logistics Park",   "lat": 2.9368, "lon": 101.3122},
]
CARGO = ["Electronics", "Auto Parts", "Food & Beverage", "Chemicals", "Furniture", "Textiles", "Machinery"]
COMPANIES = ["Klang Precision Mfg", "Pulau Indah Logistics", "Selat Freight", "Bayu Cold Chain",
             "Harbour Tech Assembly", "Straits Auto Parts", "Teluk Trading"]

# Each gate keeps its own queue that rises and falls
queues = {g["gate_id"]: random.randint(2, 6) for g in GATES}


def make_event(tick: int, now: datetime | None = None) -> dict:
    gate = random.choice(GATES)
    gid = gate["gate_id"]

    # Normal movement: small random change, gently pulled back to each gate's normal level
    q = queues[gid]
    base = {"G1": 7, "G2": 6, "G3": 11, "G4": 4}[gid]
    q = q + random.choice([-2, -1, 0, 1, 2]) + round((base - q) * 0.2)
    # Every ~5 minutes, North Cargo Gate (G2) gets congested for ~1 minute (for the alert demo)
    if gid == "G2" and (tick % 300) < 60:
        q = q + random.randint(4, 7)
    queues[gid] = max(0, min(q, 40))

    q = queues[gid]
    wait = round(q * random.uniform(1.5, 2.5) + random.uniform(0, 3), 1)
    status = "Congested" if q > 20 else ("Busy" if q > 10 else "Normal")
    direction = random.choice(["IN", "IN", "OUT"])

    return {
        "event_id": str(uuid.uuid4()),
        "event_time": (now or datetime.now(timezone.utc)).isoformat(),
        "gate_id": gid,
        "gate_name": gate["gate_name"],
        "lat": gate["lat"],
        "lon": gate["lon"],
        "direction": direction,
        "truck_plate": f"HFZ {random.randint(1000, 9999)}",
        "company": random.choice(COMPANIES),
        "cargo_type": random.choice(CARGO),
        "container_id": f"HFZU{random.randint(1000000, 9999999)}",
        "queue_length": q,
        "wait_minutes": wait,
        "status": status,
    }


CHAOS_KINDS = ["duplicate", "null_gate", "bad_queue", "negative_wait", "bad_time", "unknown_gate", "late"]


def add_chaos(events: list, rate: float, rng: random.Random) -> list:
    """Break some events on purpose so the data-quality checks have something to catch."""
    out = []
    for ev in events:
        out.append(ev)
        if rng.random() >= rate:
            continue
        kind = rng.choice(CHAOS_KINDS)
        bad = dict(ev)
        if kind == "duplicate":
            out.append(bad)                       # same event_id sent twice
            continue
        if kind == "null_gate":
            bad["gate_id"] = None
        elif kind == "bad_queue":
            bad["queue_length"] = "abc"
        elif kind == "negative_wait":
            bad["wait_minutes"] = -5.0
        elif kind == "bad_time":
            bad["event_time"] = "not-a-date"
        elif kind == "unknown_gate":
            bad["gate_id"] = "G9"
        elif kind == "late":                      # arrives 3 hours late (valid, just late)
            t = datetime.fromisoformat(ev["event_time"]) - timedelta(hours=3)
            bad["event_time"] = t.isoformat()
        out[-1] = bad
    return out


def write_files(folder: str, hours: float, chaos: float, seed: int) -> None:
    """Backfill: write events for the past N hours as JSON-lines files, one file per 10 minutes."""
    rng = random.Random(seed)
    random.seed(seed)
    os.makedirs(folder, exist_ok=True)
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    t = end - timedelta(hours=hours)
    tick, total, files = 0, 0, 0
    while t < end:
        chunk_end = min(t + timedelta(minutes=10), end)
        events = []
        while t < chunk_end:
            for _ in range(rng.randint(2, 5)):
                events.append(make_event(tick, t + timedelta(seconds=rng.uniform(0, 2))))
            tick += 2
            t += timedelta(seconds=2)
        events = add_chaos(events, chaos, rng)
        name = os.path.join(folder, f"gate_events_{chunk_end:%Y%m%d_%H%M}.jsonl")
        with open(name, "w", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev) + "\n")
        total += len(events)
        files += 1
    print(f"Wrote {total} events in {files} files to {os.path.abspath(folder)} (chaos rate {chaos})")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="print events, do not send")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between batches")
    parser.add_argument("--minutes", type=float, default=30, help="stop after this many minutes")
    parser.add_argument("--to-file", metavar="FOLDER", help="write JSON-lines files here instead of sending")
    parser.add_argument("--backfill-hours", type=float, default=24, help="with --to-file: hours of history")
    parser.add_argument("--chaos", type=float, default=0.0, help="with --to-file: share of events to break (0-1)")
    parser.add_argument("--seed", type=int, default=None, help="with --to-file: random seed (repeatable data)")
    args = parser.parse_args()

    if args.to_file:
        write_files(args.to_file, args.backfill_hours, args.chaos,
                    args.seed if args.seed is not None else int(time.time()))
        return

    load_dotenv()
    producer = None
    if not args.dry_run:
        from azure.eventhub import EventHubProducerClient, EventData, TransportType
        conn = os.getenv("EVENTSTREAM_CONNECTION_STRING")
        hub = os.getenv("EVENTSTREAM_ENTITY_NAME")
        if not conn or not hub:
            raise SystemExit("Missing EVENTSTREAM_CONNECTION_STRING or EVENTSTREAM_ENTITY_NAME in .env")
        # WebSockets over port 443 work better on office networks
        producer = EventHubProducerClient.from_connection_string(
            conn, eventhub_name=hub, transport_type=TransportType.AmqpOverWebsocket)

    end = time.time() + args.minutes * 60
    tick, sent = 0, 0
    print(f"Simulator started ({'DRY RUN' if args.dry_run else 'SENDING'}). Press Ctrl+C to stop.")
    try:
        while time.time() < end:
            batch_events = [make_event(tick) for _ in range(random.randint(2, 5))]
            if producer:
                batch = producer.create_batch()
                for ev in batch_events:
                    batch.add(EventData(json.dumps(ev)))
                producer.send_batch(batch)
            sent += len(batch_events)
            last = batch_events[-1]
            print(f"[{datetime.now():%H:%M:%S}] sent {len(batch_events)} | total {sent} | "
                  f"{last['gate_id']} queue={last['queue_length']} {last['status']}")
            tick += int(args.interval)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by you.")
    finally:
        if producer:
            producer.close()
        print(f"Done. Total events: {sent}")


if __name__ == "__main__":
    main()
