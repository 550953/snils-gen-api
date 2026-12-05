"""Body of an API answer: the stub keeps `.content`, a real JSONResponse only has `.body`."""
import json


def payload(r):
    c = getattr(r, "content", None)
    if isinstance(c, (dict, list)):
        return c
    return json.loads(r.body)
