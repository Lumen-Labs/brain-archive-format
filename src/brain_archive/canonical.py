import base64
import hashlib
import math
from datetime import date, datetime

import rfc8785

MAX_SAFE_INTEGER = 2**53 - 1
TAG = "$type"


def _tag(name, value):
    return {TAG: name, "value": value}


def encode_value(value):
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        if abs(value) > MAX_SAFE_INTEGER:
            return _tag("integer", str(value))
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return _tag("float", "NaN")
        if math.isinf(value):
            return _tag("float", "Infinity" if value > 0 else "-Infinity")
        if value.is_integer():
            return _tag("float", repr(value))
        return value
    if isinstance(value, datetime):
        return _tag("datetime", value.isoformat())
    if isinstance(value, date):
        return _tag("date", value.isoformat())
    if isinstance(value, (bytes, bytearray)):
        return _tag("bytes", base64.b64encode(bytes(value)).decode("ascii"))
    if isinstance(value, (list, tuple)):
        return [encode_value(item) for item in value]
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("object keys must be strings")
        encoded = {key: encode_value(item) for key, item in value.items()}
        return _tag("object", encoded) if TAG in value else encoded
    raise TypeError(f"unsupported value type: {type(value).__name__}")


def decode_value(value):
    if isinstance(value, list):
        return [decode_value(item) for item in value]
    if not isinstance(value, dict):
        return value
    if TAG not in value:
        return {key: decode_value(item) for key, item in value.items()}
    name, inner = value[TAG], value["value"]
    if name == "integer":
        return int(inner)
    if name == "float":
        return float(inner)
    if name == "datetime":
        return datetime.fromisoformat(inner)
    if name == "date":
        return date.fromisoformat(inner)
    if name == "bytes":
        return base64.b64decode(inner)
    if name == "object":
        return {key: decode_value(item) for key, item in inner.items()}
    raise ValueError(f"unknown value tag: {name}")


def canonical_bytes(value):
    return rfc8785.dumps(value)


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()
