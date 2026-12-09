"""
HFZ Live Gate Simulator (fictional data)
Sends fake truck events from 4 HFZ gates to a Microsoft Fabric Eventstream
(custom endpoint, Event Hub protocol).

Usage:
  python gate_simulator.py --dry-run      # print events only, send nothing
  python gate_simulator.py                # send events to Fabric
"""
import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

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


def make_event(tick: int) -> dict:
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
        "event_time": datetime.now(timezone.utc).isoformat(),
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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="print events, do not send")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between batches")
    parser.add_argument("--minutes", type=float, default=30, help="stop after this many minutes")
    args = parser.parse_args()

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
