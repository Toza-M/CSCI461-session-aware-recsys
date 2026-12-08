"""Validate the shared contract (docs/CONTRACT.md, contracts/*.schema.json).

Usage (in a virtualenv: pip install -r requirements-dev.txt):
  python scripts/validate_contract.py                      # examples + ports (offline)
  python scripts/validate_contract.py --kafka-topic shop-events-contract-test [--bootstrap 127.0.0.1:9094]

Checks:
  examples  every contracts/examples/<schema>.*valid.json passes its schema and the extra
            semantic rules, and every *.invalid.json FAILS (keys starting with "_" are notes
            and are removed before validation)
  ports     every row of the ports table in docs/CONTRACT.md section 7 matches docker-compose.yml,
            and every port published in docker-compose.yml appears in that table
  kafka     (optional) every message on a topic validates against event.schema.json, with
            key == user_session and event_ts == event_time
Exits 1 if any check fails.
"""
import argparse
import calendar
import glob
import json
import os
import re
import sys
import time
import uuid

import yaml
from jsonschema import Draft202012Validator

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CONTRACTS = os.path.join(ROOT, "contracts")
SCHEMAS = ("event", "session_recommendation", "api_response")
FAILURES = []


def report(ok: bool, name: str, detail: str = ""):
    print(f"{'PASS' if ok else 'FAIL'}: {name}{(' - ' + detail) if detail else ''}")
    if not ok:
        FAILURES.append(name)


def load_validator(schema: str) -> Draft202012Validator:
    with open(os.path.join(CONTRACTS, f"{schema}.schema.json"), encoding="utf-8") as f:
        doc = json.load(f)
    Draft202012Validator.check_schema(doc)
    return Draft202012Validator(doc)


# ------------------------------------------------------------------ semantic rules (beyond JSON Schema)
def semantic_errors(schema: str, doc: dict) -> list:
    errs = []
    if schema == "event":
        try:
            expected = calendar.timegm(time.strptime(doc["event_time"][:19], "%Y-%m-%d %H:%M:%S")) * 1000
            if doc["event_ts"] != expected:
                errs.append(f"event_ts {doc['event_ts']} != event_time as epoch ms {expected}")
        except (KeyError, ValueError, TypeError) as exc:
            errs.append(f"event_time/event_ts unreadable: {exc}")
    if schema in ("session_recommendation", "api_response"):
        items = doc.get("items", [])
        scores = [i.get("score") for i in items]
        if scores != sorted(scores, reverse=True):
            errs.append("items are not sorted by score descending")
        ids = [i.get("product_id") for i in items]
        if len(ids) != len(set(ids)):
            errs.append("duplicate product_id in items")
    if schema == "session_recommendation":
        if doc.get("written_at", 0) < doc.get("last_sent_at", 0):
            errs.append("written_at is before last_sent_at (negative delay)")
    if schema == "api_response":
        if isinstance(doc.get("k"), int) and len(doc.get("items", [])) > doc["k"]:
            errs.append("more items than k")
    return errs


def all_errors(validator, schema: str, doc: dict) -> list:
    errs = [f"{'/'.join(map(str, e.absolute_path)) or '(root)'}: {e.message}"
            for e in sorted(validator.iter_errors(doc), key=lambda e: list(e.absolute_path))]
    if not errs:
        errs = semantic_errors(schema, doc)
    return errs


# ------------------------------------------------------------------ examples
def check_examples():
    print("== Examples")
    for schema in SCHEMAS:
        validator = load_validator(schema)
        files = sorted(glob.glob(os.path.join(CONTRACTS, "examples", f"{schema}.*.json")))
        valid = [f for f in files if f.endswith("valid.json") and not f.endswith(".invalid.json")]
        invalid = [f for f in files if f.endswith(".invalid.json")]
        report(bool(valid) and bool(invalid), f"{schema}: has valid and invalid examples",
               f"{len(valid)} valid, {len(invalid)} invalid")
        for path in valid + invalid:
            with open(path, encoding="utf-8") as f:
                doc = {k: v for k, v in json.load(f).items() if not k.startswith("_")}
            errs = all_errors(validator, schema, doc)
            name = os.path.basename(path)
            if path in valid:
                report(not errs, f"{name} is valid", "; ".join(errs))
            else:
                report(bool(errs), f"{name} is rejected", "; ".join(errs) if errs else "it was ACCEPTED")


# ------------------------------------------------------------------ ports
def contract_port_rows():
    """Rows of the table under '## 7.' in CONTRACT.md: (label, compose service, host addr, internal addr)."""
    with open(os.path.join(ROOT, "docs", "CONTRACT.md"), encoding="utf-8") as f:
        text = f.read()
    section = re.search(r"^## 7\..*?(?=^## 8\.)", text, re.S | re.M)
    if not section:
        return []
    rows = []
    for line in section.group(0).splitlines():
        cells = [c.strip().strip("`") for c in line.strip().strip("|").split("|")]
        if len(cells) >= 4 and re.fullmatch(r"[a-z][a-z-]*", cells[1]):
            rows.append(tuple(cells[:4]))
    return rows


def check_ports():
    print("== Ports: docs/CONTRACT.md section 7 vs docker-compose.yml")
    with open(os.path.join(ROOT, "docker-compose.yml"), encoding="utf-8") as f:
        services = yaml.safe_load(f)["services"]
    published = {}                                   # (service, host_port) -> container_port
    for name, svc in services.items():
        for p in svc.get("ports", []):
            m = re.fullmatch(r"127\.0\.0\.1:(\d+):(\d+)", str(p))
            if not m:
                report(False, f"{name} port {p} is bound to 127.0.0.1")
                continue
            published[(name, m.group(1))] = m.group(2)
    rows = contract_port_rows()
    report(bool(rows), "ports table found", f"{len(rows)} rows")
    print(f"  {'service':<26} {'compose':<18} {'contract host':<20} {'compose host':<20} {'contract internal':<22} result")
    seen = set()
    for label, svc, host, internal in rows:
        problems, compose_host = [], "-"
        if svc not in services:
            problems.append(f"no compose service {svc}")
        hm = re.search(r"127\.0\.0\.1:(\d+)", host)
        if hm:
            key = (svc, hm.group(1))
            seen.add(key)
            if key in published:
                compose_host = f"127.0.0.1:{hm.group(1)}->{published[key]}"
            else:
                problems.append(f"127.0.0.1:{hm.group(1)} not published by {svc}")
        im = re.fullmatch(r"(?:[a-z]+://)?([a-z-]+):(\d+)", internal)
        if im and svc in services:
            host_name, port = im.groups()
            svc_cfg = services[svc]
            names = {svc, svc_cfg.get("hostname"), svc_cfg.get("container_name")}
            container_ports = {v for (s, _), v in published.items() if s == svc}
            if host_name not in names:
                problems.append(f"host {host_name} is not {svc}")
            if port not in container_ports and not re.search(rf"\b{port}\b", json.dumps(svc_cfg)):
                problems.append(f"port {port} not in {svc} config")
        elif internal not in ("-", "—", ""):
            problems.append(f"cannot parse internal address {internal!r}")
        ok = not problems
        print(f"  {label:<26} {svc:<18} {host:<20} {compose_host:<20} {internal:<22} "
              f"{'OK' if ok else 'MISMATCH: ' + '; '.join(problems)}")
        if not ok:
            FAILURES.append(f"port row {label}")
    missing = [f"{s} 127.0.0.1:{h}" for (s, h) in published if (s, h) not in seen]
    report(not missing, "every published compose port is in the contract", ", ".join(missing))


# ------------------------------------------------------------------ kafka
def check_kafka(topic: str, bootstrap: str, idle_s: float = 5.0):
    from confluent_kafka import Consumer
    print(f"== Kafka: every message on {topic} vs event.schema.json")
    validator = load_validator("event")
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"contract-check-{uuid.uuid4().hex[:8]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    total, bad, examples, last = 0, 0, [], time.time()
    while time.time() - last < idle_s:
        msg = c.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            raise SystemExit(f"consumer error: {msg.error()}")
        last = time.time()
        total += 1
        try:
            doc = json.loads(msg.value())
            errs = all_errors(validator, "event", doc)
            if msg.key() is None or msg.key().decode() != doc.get("user_session"):
                errs.append("message key != user_session")
        except ValueError as exc:
            errs = [f"not JSON: {exc}"]
        if errs:
            bad += 1
            if len(examples) < 5:
                examples.append(f"partition {msg.partition()} offset {msg.offset()}: {'; '.join(errs)}")
    c.close()
    report(total > 0, "messages consumed", str(total))
    report(bad == 0, "every message valid", f"{total - bad}/{total} valid")
    for e in examples:
        print(f"  {e}")


def main() -> int:
    ap = argparse.ArgumentParser(description="Validate the shared contract.")
    ap.add_argument("--kafka-topic", help="also validate every message on this topic (never shop-events in tests)")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9094"))
    ap.add_argument("--skip-examples", action="store_true")
    ap.add_argument("--skip-ports", action="store_true")
    args = ap.parse_args()
    if not args.skip_examples:
        check_examples()
    if not args.skip_ports:
        check_ports()
    if args.kafka_topic:
        check_kafka(args.kafka_topic, args.bootstrap)
    print("== " + ("ALL CONTRACT CHECKS PASSED" if not FAILURES else f"FAILED: {', '.join(FAILURES)}"))
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
