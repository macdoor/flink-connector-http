#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""bisect_t45.py — 终局双对照：
T4 单键 id + 纯键列（无 payload）→ 判「无非键物理列」
T5 复合 2 键 + payload 非键列    → 判「复合键」
（两腿均流式取回 + VALUES 源，排除已裁定变量）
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

META = (
    "call_error_string STRING METADATA FROM 'error-string' VIRTUAL,"
    "call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
    "call_headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,"
    "call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL"
)

WITH = (
    ") WITH ("
    "'connector' = 'http',"
    "'format' = 'json',"
    "'url' = 'http://127.0.0.1:18099/empty',"
    "'lookup-method' = 'POST',"
    "'async-polling' = 'true',"
    "'http.source.lookup.query-creator' = 'http-generic-json-query',"
    "'http.source.lookup.http-version' = 'HTTP_1_1',"
    "'http.source.lookup.connection.timeout' = '5s',"
    "'http.source.lookup.request.timeout' = '10000',"
    "'http.source.lookup.request.thread-pool.size' = '1',"
    "'http.source.lookup.response.thread-pool.size' = '1',"
    "'lookup.max-retries' = '0',"
    "'http.source.lookup.continue-on-error' = 'true'"
    ");"
)

T4 = [
    f"CREATE TEMPORARY TABLE shape_lookup (id STRING, {META.rstrip(',')}){WITH}",
    "CREATE TEMPORARY VIEW probe_src AS "
    "SELECT tt.asset_id, PROCTIME() AS proc_time "
    "FROM (VALUES ('probe-shape-3-inner')) AS tt (asset_id);",
    "SELECT 'T4_SINGLEKEY_PUREKEYCOLS' AS sentinel, l.id, "
    f"l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state "
    "FROM probe_src a "
    "LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
    "ON a.asset_id = l.id;",
]

T5 = [
    "CREATE TEMPORARY TABLE shape_lookup ("
    "asset_id STRING, bucket STRING, payload STRING, " + META + WITH,
    "CREATE TEMPORARY VIEW probe_src AS "
    "SELECT tt.asset_id, tt.bucket, PROCTIME() AS proc_time "
    "FROM (VALUES ('probe-shape-3-inner', 'dict-docs')) AS tt (asset_id, bucket);",
    "SELECT 'T5_TWOKEY_WITHPAYLOAD' AS sentinel, l.asset_id, l.payload, "
    "l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state "
    "FROM probe_src a "
    "LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
    "ON a.asset_id = l.asset_id AND a.bucket = l.bucket;",
]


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


def fetch(gw, sql, want=4, timeout_s=90):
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
        for leg, tag, stmts in (
            ("T4", "T4_SINGLEKEY_PUREKEYCOLS", T4),
            ("T5", "T5_TWOKEY_WITHPAYLOAD", T5),
        ):
            gw = Gateway(GW)
            gw.open()
            errs = []
            for idx, s in enumerate(stmts[:-1]):
                try:
                    gw.run(s)
                except Exception as e:
                    errs.append({"idx": idx, "head": s.splitlines()[0][:50], "err": str(e)[:120]})
            result["legs"].setdefault(leg, {})["stmt_errors"] = errs
            if errs:
                print(f"[{leg}] stmt_errors={errs}", file=sys.stderr)
            # LEFT 腿 + INNER 对照腿（同 lookup 表）——容错版
            try:
                cols, rows = fetch(gw, stmts[-1])
            except Exception as e:
                result["legs"][leg]["left_error"] = str(e)[:120]
                rows = []
            inner_sql = stmts[-1].replace("LEFT JOIN", "JOIN").replace(tag, tag + "_INNER")
            try:
                icols, irows = fetch(gw, inner_sql)
            except Exception as e:
                result["legs"][leg]["inner_error"] = str(e)[:120]
                irows = []
            mine = [r for r in rows if r and r[0] == tag]
            inner_mine = [r for r in irows if r and r[0] == tag + "_INNER"]
            facts = any(any(v is not None for v in r[2:]) for r in mine)
            result["legs"][leg] = {
                "left": "FACTS_VISIBLE" if facts else ("ALL_NULL" if mine else "NO_ROW"),
                "inner_rows": len(inner_mine),
                "inner_sample": inner_mine[:1],
                "sample": mine[:1],
            }
            print(f"[{leg}] left={result['legs'][leg]['left']} inner_rows={len(inner_mine)} {inner_mine[:1]}", file=sys.stderr)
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
