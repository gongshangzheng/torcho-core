#!/usr/bin/env python3
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, "config.json"), encoding="utf-8") as handle:
    CONFIG = json.load(handle)

COUNTS = {}


def page(name, key):
    pages = CONFIG.get(name) or [{}]
    index = COUNTS.get(key, 0)
    COUNTS[key] = index + 1
    return dict(pages[min(index, len(pages) - 1)])


def success(ident, result):
    return {"jsonrpc": "2.0", "id": ident, "result": result}


def failure(ident, code, message):
    return {"jsonrpc": "2.0", "id": ident, "error": {"code": code, "message": message}}


def handle(ident, method, params):
    if method in CONFIG.get("fail_methods", []):
        return failure(ident, -32601, "method not found")
    if method == "initialize":
        if CONFIG.get("omit_codex_home"):
            return success(ident, {})
        home = CONFIG.get("codex_home_override") or os.environ.get("CODEX_HOME", "")
        result = {"codexHome": home}
        if "capabilities" in CONFIG:
            result["capabilities"] = CONFIG["capabilities"]
        return success(ident, result)
    if method == "thread/read":
        result = {"thread": CONFIG.get("thread", {})}
        if "thread_read_items_revision" in CONFIG:
            result["itemsRevision"] = CONFIG["thread_read_items_revision"]
        return success(ident, result)
    if method == "thread/turns/list":
        return success(ident, page("turn_pages", "turns"))
    if method == "thread/items/list":
        return success(ident, page("item_pages", "items"))
    if method == "thread/items/read":
        item_ids = params.get("itemIds") or []
        key = "%s/%s" % (params.get("turnId", ""), item_ids[0] if item_ids else "")
        return success(ident, CONFIG.get("item_reads", {}).get(key, {"data": []}))
    if method == "thread/searchOccurrences":
        return success(ident, page("occurrence_pages", "occurrences"))
    if method == "thread/start":
        return success(ident, CONFIG.get("start_response", {}))
    if method == "thread/resume":
        return success(ident, CONFIG.get("resume_response", CONFIG.get("start_response", {})))
    return failure(ident, -32601, "unknown method")


for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    request = json.loads(raw)
    if "id" not in request:
        continue
    if "raw_stdout" in CONFIG:
        sys.stdout.write(CONFIG["raw_stdout"])
        sys.stdout.flush()
        break
    reply = handle(request["id"], request.get("method", ""), request.get("params") or {})
    sys.stdout.write(json.dumps(reply) + "\n")
    sys.stdout.flush()
