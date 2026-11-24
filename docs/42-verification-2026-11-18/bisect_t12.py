#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""bisect_t12.py — 终极对照：T1 流式取回判 INSERT 链；T2 datagen 源 + INSERT 判 VALUES 源。"""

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
TM_OUT = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.out"
TM_LOG = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.log"

LOOKUP_DDL = """
CREATE TEMPORARY TABLE shape_lookup (
  root_asset_id STRING,
  root_file_id BIGINT,
  bucket STRING,
  object_key STRING,
  file_name STRING,
  byte_size BIGINT,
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
"""

T1_SELECT = """
SELECT 'T1_STREAM_VALUES' AS sentinel, l.root_asset_id,
       l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state
FROM (VALUES ('probe-shape-3-inner', CAST(-1 AS BIGINT), 'dict-docs',
              '2026/11/19/probe-shape-3-inner.zip', 'probe-shape-3-inner.zip', CAST(187 AS BIGINT)))
     AS tt (asset_id, file_id, bucket, object_key, file_name, byte_size),
LATERAL TABLE (dummy) -- placeholder removed below
"""

# T1 正确形态：VALUES 包一层 VIEW 加 proc_time（与 gen12 同构），流式 SELECT 取回
T1_STATEMENTS = [
    LOOKUP_DDL,
    "CREATE TEMPORARY VIEW probe_src AS "
    "SELECT tt.asset_id, tt.file_id, tt.bucket, tt.object_key, tt.file_name, tt.byte_size, "
    "PROCTIME() AS proc_time "
    "FROM (VALUES ('probe-shape-3-inner', CAST(-1 AS BIGINT), 'dict-docs', "
    "'2026/11/19/probe-shape-3-inner.zip', 'probe-shape-3-inner.zip', CAST(187 AS BIGINT))) "
    "AS tt (asset_id, file_id, bucket, object_key, file_name, byte_size);",
    "SELECT 'T1_STREAM_VALUES' AS sentinel, l.root_asset_id, "
    "l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state "
    "FROM probe_src a "
    "LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
    "ON a.asset_id = l.root_asset_id AND a.file_id = l.root_file_id AND a.bucket = l.bucket "
    "AND a.object_key = l.object_key AND a.file_name = l.file_name AND a.byte_size = l.byte_size;",
]

T2_STATEMENTS = [
    LOOKUP_DDL,
    "CREATE TEMPORARY TABLE print_probe_out ("
    "sentinel STRING, root_asset_id STRING, call_error_string STRING, call_status_code INT,"
    " call_headers MAP<STRING, ARRAY<STRING>>, call_completion_state STRING"
    ") WITH ('connector' = 'print');",
    "CREATE TEMPORARY VIEW probe_src AS "
    "SELECT asset_id, file_id, bucket, object_key, file_name, byte_size, "
    "PROCTIME() AS proc_time "
    "FROM (VALUES ('probe-shape-3-inner', CAST(-1 AS BIGINT), 'dict-docs', "
    "'2026/11/19/probe-shape-3-inner.zip', 'probe-shape-3-inner.zip', CAST(187 AS BIGINT))) "
    "AS tt (asset_id, file_id, bucket, object_key, file_name, byte_size);",
    "INSERT INTO print_probe_out "
    "SELECT 'T2_DATAGEN_INSERT' AS sentinel, l.root_asset_id, "
    "l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state "
    "FROM probe_src a "
    "LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
    "ON a.asset_id = l.root_asset_id AND a.file_id = l.root_file_id AND a.bucket = l.bucket "
    "AND a.object_key = l.object_key AND a.file_name = l.file_name AND a.byte_size = l.byte_size;",
]

T3_STATEMENTS = [
    # T3：datagen 源 + 流式取回（预期绿——七腿已证；补一致性对照）
    LOOKUP_DDL,
    "CREATE TEMPORARY VIEW probe_src AS "
    "SELECT 'probe-shape-3-inner' AS asset_id, CAST(-1 AS BIGINT) AS file_id, "
    "'dict-docs' AS bucket, '2026/11/19/probe-shape-3-inner.zip' AS object_key, "
    "'probe-shape-3-inner.zip' AS file_name, CAST(187 AS BIGINT) AS byte_size, "
    "PROCTIME() AS proc_time "
    "FROM TABLE(NOT_EXISTING_YET);",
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


def submit_select_fetch(gw, sql, want, timeout_s=60):
    st, body = http_json("POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": sql})
    handle = unwrap(body, "operationHandle")
    if not isinstance(handle, str) or not handle:
        raise RuntimeError(f"SELECT 提交失败: {body}")
    return gw.fetch_rows(handle, want, time.time() + timeout_s)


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
        # ---- T1: 流式取回 + VALUES 源（判 INSERT 链是否为开关）----
        gw = Gateway(GW)
        gw.open()
        for s in T1_STATEMENTS[:-1]:
            gw.run(s)
        cols, rows = submit_select_fetch(gw, T1_STATEMENTS[-1], 4, timeout_s=90)
        print(f"[T1] raw cols={cols} rows={rows}", file=sys.stderr)
        t1_rows = [r for r in rows if r and r[0] == "T1_STREAM_VALUES"]
        t1_facts = any(
            (len(r) > 4 and (r[3] == 200 or r[5] == "SUCCESS")) for r in t1_rows
        )
        result["legs"]["T1"] = {
            "verdict": "FACTS_VISIBLE" if t1_facts else ("ALL_NULL" if t1_rows else "NO_ROW"),
            "sample": rows[:2],
        }
        print(f"[T1] -> {result['legs']['T1']['verdict']} {t1_rows[:1]}", file=sys.stderr)
        try:
            http_json("DELETE", f"{gw.base}/v1/sessions/{gw.sid}")
        except Exception:
            pass

        # ---- T2: INSERT print + VALUES 源（判 VALUES 源是否为开关）----
        gw = Gateway(GW)
        gw.open()
        handle = None
        for s in T2_STATEMENTS:
            if s.upper().startswith("INSERT"):
                st, body = http_json(
                    "POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": s}
                )
                handle = unwrap(body, "operationHandle")
            else:
                gw.run(s)
        time.sleep(20)
        rows = grep("T2_DATAGEN_INSERT")
        t2_facts = any(("200" in l) or ("SUCCESS" in l) for l in rows)
        result["legs"]["T2"] = {
            "verdict": "FACTS_VISIBLE" if t2_facts else ("ALL_NULL" if rows else "NO_ROW"),
            "rows": rows[:2],
        }
        print(f"[T2] -> {result['legs']['T2']['verdict']} {rows[:1]}", file=sys.stderr)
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
