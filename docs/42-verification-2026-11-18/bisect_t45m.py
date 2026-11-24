#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""bisect_t45m.py — T4/T5 手工精确 SQL 版（无 f-string 拼接），全部流式取回 + INNER 对照。

T4 单键(id)+纯键列+四列metadata  → 判「无非键物理列」
T5 复合2键(asset_id,bucket)+payload+四列metadata → 判「复合键」
"""

import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "/root/probe")
from probe_http_lookup_metadata import Gateway, cancel_probe_jobs, http_json, unwrap

GW = "http://127.0.0.1:8083"
STUB_PORT = 18099

T4_STMTS = [
    """
CREATE TEMPORARY TABLE shape_lookup (
  id STRING,
  call_error_string STRING METADATA FROM 'error-string' VIRTUAL,
  call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,
  call_headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,
  call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'url' = 'http://127.0.0.1:18099/empty',
  'lookup-method' = 'POST',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.http-version' = 'HTTP_1_1',
  'http.source.lookup.connection.timeout' = '5s',
  'http.source.lookup.request.timeout' = '10000',
  'http.source.lookup.request.thread-pool.size' = '1',
  'http.source.lookup.response.thread-pool.size' = '1',
  'lookup.max-retries' = '0',
  'http.source.lookup.continue-on-error' = 'true'
);
""",
    """
CREATE TEMPORARY VIEW probe_src AS
SELECT tt.asset_id, PROCTIME() AS proc_time
FROM (VALUES ('probe-shape-3-inner')) AS tt (asset_id);
""",
]

T4_LEFT = """
SELECT 'T4_SINGLEKEY_PUREKEYCOLS' AS sentinel, l.id,
       l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state
FROM probe_src a
LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l
ON a.asset_id = l.id;
"""

T5_STMTS = [
    """
CREATE TEMPORARY TABLE shape_lookup (
  asset_id STRING,
  bucket STRING,
  payload STRING,
  call_error_string STRING METADATA FROM 'error-string' VIRTUAL,
  call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,
  call_headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,
  call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'url' = 'http://127.0.0.1:18099/empty',
  'lookup-method' = 'POST',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.http-version' = 'HTTP_1_1',
  'http.source.lookup.connection.timeout' = '5s',
  'http.source.lookup.request.timeout' = '10000',
  'http.source.lookup.request.thread-pool.size' = '1',
  'http.source.lookup.response.thread-pool.size' = '1',
  'lookup.max-retries' = '0',
  'http.source.lookup.continue-on-error' = 'true'
);
""",
    """
CREATE TEMPORARY VIEW probe_src AS
SELECT tt.asset_id, tt.bucket, PROCTIME() AS proc_time
FROM (VALUES ('probe-shape-3-inner', 'dict-docs')) AS tt (asset_id, bucket);
""",
]

T5_LEFT = """
SELECT 'T5_TWOKEY_WITHPAYLOAD' AS sentinel, l.asset_id, l.payload,
       l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state
FROM probe_src a
LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l
ON a.asset_id = l.asset_id AND a.bucket = l.bucket;
"""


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


def fetch(gw, sql, want=4, timeout_s=75):
    st, body = http_json("POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": sql})
    handle = unwrap(body, "operationHandle")
    if not isinstance(handle, str) or not handle:
        raise RuntimeError(f"SELECT 提交失败: {body}")
    return gw.fetch_rows(handle, want, time.time() + timeout_s)


def main():
    server = ThreadingHTTPServer(("127.0.0.1", STUB_PORT), EmptyStub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    result = {"legs": {}, "error": None}
    try:
        for leg, stmts, left in (("T4", T4_STMTS, T4_LEFT), ("T5", T5_STMTS, T5_LEFT)):
            gw = Gateway(GW)
            gw.open()
            errs = []
            for idx, s in enumerate(stmts):
                try:
                    gw.run(s)
                except Exception as e:
                    errs.append({"idx": idx, "err": str(e)[:100]})
            left_rows, inner_rows = [], []
            try:
                cols, rows = fetch(gw, left)
                left_rows = [r for r in rows if r and str(r[0]).startswith(leg + "_")]
                inner_sql = left.replace("LEFT JOIN", "JOIN")
                icols, irows = fetch(gw, inner_sql)
                inner_rows = [r for r in irows if r and str(r[0]).startswith(leg + "_")]
            except Exception as e:
                errs.append({"fetch": str(e)[:100]})
            facts = any(
                any(v is not None for v in r[2:])
                for r in left_rows
                if len(r) > 2
            )
            result["legs"][leg] = {
                "stmt_errors": errs,
                "left": (
                    "FACTS_VISIBLE"
                    if facts
                    else ("ALL_NULL" if left_rows else "NO_ROW")
                ),
                "left_sample": left_rows[:1],
                "inner_rows": len(inner_rows),
                "inner_sample": inner_rows[:1],
            }
            print(
                f"[{leg}] {result['legs'][leg]['left']} inner={len(inner_rows)} errs={errs}",
                file=sys.stderr,
            )
            try:
                http_json("DELETE", f"{gw.base}/v1/sessions/{gw.sid}")
            except Exception:
                pass
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
    finally:
        try:
            cancel_probe_jobs("http://127.0.0.1:8081")
        except Exception as e:
            result["cleanup_error"] = str(e)
        server.shutdown()
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
