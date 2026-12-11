#!/usr/bin/env python3
"""
genai_dashboard.py
SCSE 3143 Ubiquitous Computing - Smart Agriculture & Precision Irrigation SIL

Member 4: Analytics, GenAI Offloader & Fault-Injection Lead (Tiong Tiew Cheng, A24CS0203)
Subsystem: Host-Side UDP JSON Telemetry Dashboard & GenAI Agronomic Advisor
  - Listens on UDP port 5555 for aggregated JSON telemetry & async anomaly alerts
    sent from QNX Process 3 (telemetry_genai_client) via QEMU host bridge (10.0.2.2:5555).
  - Generates precision-irrigation & water-security advisories (SDG 2 & SDG 6),
    supporting both zero-dependency local inference and optional live Gemini API calls
    when GEMINI_API_KEY is configured with --use-gemini.
  - Persists telemetry snapshots to JSONL for Phase 3 report verification.
"""

import argparse
import datetime
import json
import os
import socket
import sys
import urllib.error
import urllib.request

MOISTURE_LOW_THRESH = 30.0
MOISTURE_HIGH_THRESH = 75.0
TANK_DRYRUN_THRESH = 10.0
TEMP_HEAT_SPIKE_THRESH = 38.0


def generate_local_advisory(pkt: dict) -> str:
    """Deterministic precision-irrigation advisory aligned with SDG 2 & SDG 6."""
    event = pkt.get("event", "telemetry")
    sensor_id = int(pkt.get("sensor_id", 1))
    primary = float(pkt.get("primary_value", 0.0))
    secondary = float(pkt.get("secondary_value", 0.0))
    anomaly = int(pkt.get("anomaly_flag", 0))

    if event == "async_anomaly_alert":
        return (
            "[URGENT ASYNC ALERT] Broker MsgDeliverEvent triggered. Verify Process 1 "
            "tau_1 emergency cutoff (A1=OFF, A2=CLOSED) met D1 <= 10 ms (SDG 6)."
        )

    if sensor_id == 3 or anomaly == 2:
        if primary < TANK_DRYRUN_THRESH:
            return (
                f"[CRITICAL DRY-RUN] Reservoir S3={primary:.1f}% (<10%), flow={secondary:.2f} L/min. "
                "Pump A1 hard-cutoff enforced to prevent submersible pump burnout (SDG 6)."
            )
        return (
            f"[RESERVOIR OK] Reservoir S3={primary:.1f}%, flow={secondary:.2f} L/min. "
            "Supply head healthy for scheduled micro-irrigation."
        )

    if anomaly == 1 or primary > MOISTURE_HIGH_THRESH:
        return (
            f"[OVER-SATURATION] Soil moisture S1={primary:.1f}% (>75%). "
            "Emergency valve closure active to prevent root rot and water runoff (SDG 2 & SDG 6)."
        )

    if secondary > TEMP_HEAT_SPIKE_THRESH:
        return (
            f"[HEAT-SPIKE SUPPRESSION] Ambient T_air={secondary:.1f} C (>38 C). "
            "Deferring daytime drip irrigation to minimize evapotranspiration loss (SDG 6)."
        )

    if primary > 0.0 and primary < MOISTURE_LOW_THRESH:
        return (
            f"[IRRIGATE RECOMMENDED] Soil moisture S1={primary:.1f}% (<30%) at T_air={secondary:.1f} C. "
            "Modulate Zone Drip Valves A2 proportionally to prevent crop water stress (SDG 2)."
        )

    if sensor_id == 0:
        return (
            "[STANDBY] Connected to QNX Broker; awaiting fresh S1/S2/S3 sensor telemetry "
            "from Process 1 (SmartIrrigation_SIL_1)."
        )

    return (
        f"[OPTIMAL HYDRATION] Soil moisture S1={primary:.1f}%, T_air={secondary:.1f} C. "
        "Maintain closed-loop monitoring; zero excess water expenditure (SDG 2 & SDG 6)."
    )


def generate_gemini_advisory(pkt: dict, api_key: str, model: str) -> str:
    """Optional live Gemini API GenAI advisory with graceful fallback."""
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{model}:generateContent?key={api_key}"
    )
    prompt = (
        "You are an edge-to-cloud Precision Agriculture GenAI advisor for a QNX RTOS "
        "Smart Irrigation system supporting UN SDG 2 (Zero Hunger) and SDG 6 (Clean Water). "
        "Give one concise sentence of agronomic/safety advice for this telemetry JSON: "
        f"{json.dumps(pkt)}"
    )
    body = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=4.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
            return f"[GenAI/{model}] {text}"
    except (urllib.error.URLError, KeyError, IndexError, TimeoutError, ValueError):
        return generate_local_advisory(pkt)


def format_dashboard_entry(pkt_num: int, addr, pkt: dict, advisory: str) -> str:
    now_str = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
    event = pkt.get("event", "telemetry")
    seq = pkt.get("seq", 0)
    sid = pkt.get("sensor_id", 0)
    p_val = float(pkt.get("primary_value", 0.0))
    s_val = float(pkt.get("secondary_value", 0.0))
    avg_p = float(pkt.get("avg_primary", 0.0))
    min_p = float(pkt.get("min_primary", 0.0))
    max_p = float(pkt.get("max_primary", 0.0))
    anom = int(pkt.get("anomaly_flag", 0))
    anom_tot = int(pkt.get("anomaly_total", 0))
    alerts = int(pkt.get("async_alerts", 0))
    t_blk = int(pkt.get("tamper_blocked", 0))
    t_inj = int(pkt.get("tamper_injected", 0))

    if sid == 3:
        reading_str = f"S3 Tank={p_val:5.1f}% | Flow={s_val:4.2f} L/min"
    else:
        reading_str = f"S1 Moisture={p_val:5.1f}% | S2 Temp={s_val:4.1f} C"

    status = "ANOMALY" if (anom != 0 or event == "async_anomaly_alert") else "NORMAL"
    tamper_str = f"{t_blk}/{t_inj} blocked" if t_inj > 0 else "N/A"

    lines = [
        f"---------------------------------------------------------------------",
        f"[{now_str}] Packet #{pkt_num} from {addr[0]}:{addr[1]} | Event: {event} (seq={seq}) | Status: {status}",
        f"  Telemetry : {reading_str}",
        f"  Aggregate : avg={avg_p:.2f} | min={min_p:.2f} | max={max_p:.2f} | anomalies={anom_tot} | async_alerts={alerts}",
        f"  Security  : NFR-3 Broker Tamper Rejection = {tamper_str}",
        f"  GenAI Adv : {advisory}",
    ]
    return "\n".join(lines)


def run_self_test() -> int:
    """Verifies local UDP socket delivery, JSON decoding, and advisory generation."""
    samples = [
        {
            "node": "telemetry_genai_client",
            "event": "telemetry",
            "seq": 1,
            "sensor_id": 1,
            "primary_value": 27.5,
            "secondary_value": 29.1,
            "avg_primary": 34.2,
            "min_primary": 27.5,
            "max_primary": 40.5,
            "anomaly_flag": 0,
            "anomaly_total": 0,
            "async_alerts": 0,
            "tamper_blocked": 3,
            "tamper_injected": 3,
            "timestamp_ns": 1000000000,
        },
        {
            "node": "telemetry_genai_client",
            "event": "telemetry",
            "seq": 2,
            "sensor_id": 3,
            "primary_value": 7.5,
            "secondary_value": 0.1,
            "avg_primary": 20.85,
            "min_primary": 7.5,
            "max_primary": 40.5,
            "anomaly_flag": 2,
            "anomaly_total": 1,
            "async_alerts": 1,
            "tamper_blocked": 3,
            "tamper_injected": 3,
            "timestamp_ns": 1500000000,
        },
        {
            "node": "telemetry_genai_client",
            "event": "async_anomaly_alert",
            "seq": 1,
            "sensor_id": 1,
            "primary_value": 82.4,
            "secondary_value": 29.4,
            "avg_primary": 41.3,
            "min_primary": 7.5,
            "max_primary": 82.4,
            "anomaly_flag": 1,
            "anomaly_total": 2,
            "async_alerts": 2,
            "tamper_blocked": 3,
            "tamper_injected": 3,
            "timestamp_ns": 2000000000,
        },
    ]

    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    rx.settimeout(2.0)
    port = rx.getsockname()[1]

    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"=== Host Bridge Self-Test on 127.0.0.1:{port} ===")
    for idx, sample in enumerate(samples, start=1):
        payload = json.dumps(sample).encode("utf-8")
        tx.sendto(payload, ("127.0.0.1", port))
        raw, addr = rx.recvfrom(4096)
        decoded = json.loads(raw.decode("utf-8"))
        advisory = generate_local_advisory(decoded)
        print(format_dashboard_entry(idx, addr, decoded, advisory))

    tx.close()
    rx.close()
    print("=== Host Bridge Self-Test PASSED (3/3 UDP JSON packets verified) ===")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Member 4 Host-Side UDP JSON Dashboard & GenAI Offloader (QNX Bridge)"
    )
    parser.add_argument("--bind", default="0.0.0.0", help="UDP bind IP (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=5555, help="UDP listen port (default: 5555)")
    parser.add_argument(
        "--log",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "telemetry_log.jsonl"),
        help="Output JSONL log path",
    )
    parser.add_argument(
        "--use-gemini",
        action="store_true",
        help="Use Gemini API for GenAI advisories when GEMINI_API_KEY env var is set",
    )
    parser.add_argument(
        "--model",
        default="gemini-2.0-flash",
        help="Gemini model name for --use-gemini (default: gemini-2.0-flash)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run a local UDP loopback self-test and exit",
    )
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()

    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    use_live_genai = bool(args.use_gemini and api_key)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((args.bind, args.port))
    sock.settimeout(1.0)

    print("=====================================================================")
    print(" Member 4: Smart Irrigation Host-Side Dashboard & GenAI Offloader")
    print(f" Listening UDP : {args.bind}:{args.port} (QEMU guest target: 10.0.2.2:{args.port})")
    print(f" GenAI Engine  : {'Live Gemini API (' + args.model + ')' if use_live_genai else 'Local Precision-Irrigation Advisory Engine'}")
    print(f" Telemetry Log : {args.log}")
    print(" Press Ctrl+C to stop.")
    print("=====================================================================")

    pkt_count = 0
    try:
        with open(args.log, "a", encoding="utf-8") as log_fp:
            while True:
                try:
                    raw, addr = sock.recvfrom(4096)
                except socket.timeout:
                    continue

                try:
                    pkt = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    print(f"[WARN] Dropped malformed UDP packet from {addr}: {exc}")
                    continue

                pkt_count += 1
                if use_live_genai:
                    advisory = generate_gemini_advisory(pkt, api_key, args.model)
                else:
                    advisory = generate_local_advisory(pkt)

                print(format_dashboard_entry(pkt_count, addr, pkt, advisory), flush=True)

                record = {
                    "received_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    "source": f"{addr[0]}:{addr[1]}",
                    "telemetry": pkt,
                    "advisory": advisory,
                }
                log_fp.write(json.dumps(record) + "\n")
                log_fp.flush()
    except KeyboardInterrupt:
        print(f"\n=== Host Bridge Stopped (Total packets received: {pkt_count}) ===")
    finally:
        sock.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
