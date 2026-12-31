import json


def parse(msg):
    d = json.loads(msg)
    if d.get("type") not in ("match", "last_match"):
        return None
    keys = ("product_id", "trade_id", "price", "size", "side", "time")
    if any(k not in d for k in keys):
        return None
    return {k: d[k] for k in keys}
