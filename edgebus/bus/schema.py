"""Versioned event contract."""
import math
from datetime import datetime

# event_type -> {payload field: allowed types}
PAYLOADS = {
    "telemetry": {"temperature": (int, float), "humidity": (int, float)},
    "heartbeat": {"status": (str,)},
    "alert": {"code": (str,), "severity": (int,)},
}
VERSIONS = {"1.0": {}, "2.0": {"site": (str,)}}  # extra envelope fields per version
ENVELOPE = {"schema_version": (str,), "event_id": (str,), "device_id": (str,),
            "event_type": (str,), "sequence": (int,), "occurred_at": (str,),
            "payload": (dict,)}


def _check(data, spec, prefix, errors):
    for name, types in spec.items():
        value = data.get(name)
        if name not in data:
            errors.append(f"{prefix}{name}: missing")
        elif isinstance(value, bool) or not isinstance(value, types):
            errors.append(f"{prefix}{name}: wrong type")
        elif isinstance(value, float) and not math.isfinite(value):
            errors.append(f"{prefix}{name}: not finite")
        elif value == "":
            errors.append(f"{prefix}{name}: empty")


def validate(event):
    """Return a list of errors; empty means valid."""
    if not isinstance(event, dict):
        return ["body: must be a JSON object"]
    errors = []
    _check(event, ENVELOPE, "", errors)
    if errors:
        return errors
    if event["schema_version"] not in VERSIONS:
        return ["schema_version: unsupported"]
    if event["event_type"] not in PAYLOADS:
        return ["event_type: unknown"]
    _check(event, VERSIONS[event["schema_version"]], "", errors)
    _check(event["payload"], PAYLOADS[event["event_type"]], "payload.", errors)
    if event["sequence"] < 0:
        errors.append("sequence: must be >= 0")
    try:
        ts = datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00"))
        if ts.tzinfo is None:
            errors.append("occurred_at: timezone required")
    except ValueError:
        errors.append("occurred_at: not ISO-8601")
    return errors
