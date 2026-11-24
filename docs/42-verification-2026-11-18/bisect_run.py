#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""bisect_run.py — 逐腿执行减法 SQL（S1b/S2/S3），INSERT 编译状态轮询确认。"""

import json
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "/root/probe")
from probe_http_lookup_metadata import Gateway, cancel_probe_jobs, http_json, unwrap

GW = "http://127.0.0.1:8083"
REST = "http://127.0.0.1:8081"
STUB_PORT = 18099
SENTINELS = {"S1b": "S1B_WIDE_DIRECT", "S2": "S2_SCALAR_EXPR", "S3": "S3_SCALAR_DIRECT"}
TM_OUT = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.out"
TM_LOG = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.log"


class EmptyStub(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n:
            self.rfile.read(n)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()


def submit_insert(gw, sql, wait_running_s=40):
    st, body = http_json("POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": sql})
    handle = unwrap(body, "operationHandle")
    if not isinstance(handle, str) or not handle:
        raise RuntimeError(f"INSERT 提交失败: HTTP {st} body={body}")
    deadline = time.time() + wait_running_s
    status = "UNKNOWN"
    while time.time() < deadline:
        st, body = http_json(
            "GET", f"{gw.base}/v1/sessions/{gw.sid}/operations/{handle}/status"
        )
        status = unwrap(body, "status") or "UNKNOWN"
        if status in ("RUNNING", "FINISHED", "ERROR", "FAILED", "CANCELED"):
            break
        time.sleep(1)
    return handle, status


def grep(pattern):
    hits = []
    for path in (TM_OUT, TM_LOG):
        try:
            out = subprocess.run(
                ["grep", "-h", pattern, path], capture_output=True, text=True, timeout=15
            ).stdout
            hits.extend(l for l in out.splitlines() if l.strip())
        except Exception:
            pass
    return hits


def main():
    server = ThreadingHTTPServer(("127.0.0.1", STUB_PORT), EmptyStub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    result = {"legs": {}, "error": None}
    try:
        for leg, sentinel in SENTINELS.items():
            gw = Gateway(GW)
            gw.open()
            path = f"/tmp/bisect_{leg.lower()}.sql"
            stmts, cur = [], []
            for line in open(path, encoding="utf-8"):
                s = line.strip()
                if not s or s.startswith("--"):
                    continue
                cur.append(line.rstrip("\n"))
                if s.endswith(";"):
                    stmts.append("\n".join(cur).strip())
                    cur = []
            inserted = None
            for stmt in stmts:
                if stmt.upper().startswith("INSERT"):
                    inserted, status = submit_insert(gw, stmt)
                    print(f"[{leg}] INSERT status={status}", file=sys.stderr)
                else:
                    gw.run(stmt)
            if inserted is None:
                result["legs"][leg] = {"verdict": "NO_INSERT_RUN"}
                continue
            if status in ("ERROR", "FAILED", "CANCELED"):
                result["legs"][leg] = {"verdict": f"INSERT_{status}"}
                continue
            time.sleep(20)
            rows = [l for l in grep(sentinel) if sentinel in l]
            has_facts = any(("200" in l) or ("SUCCESS" in l) for l in rows)
            result["legs"][leg] = {
                "verdict": "FACTS_VISIBLE" if has_facts else ("ALL_NULL" if rows else "NO_ROW"),
                "rows": rows[:2],
            }
            print(f"[{leg}] -> {result['legs'][leg]['verdict']}", file=sys.stderr)
            try:
                http_json("DELETE", f"{gw.base}/v1/sessions/{gw.sid}")
            except Exception:
                pass
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
    finally:
        try:
            cancel_probe_jobs(REST)
        except Exception as e:
            result["cleanup_error"] = str(e)
        server.shutdown()
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
