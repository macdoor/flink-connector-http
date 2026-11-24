#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""probe42_bisect.py — 形态③开关变量二分（42 现场，gen12 sentinel SQL 减法序列）。

基底：gen12 原文（已复现全 NULL）。逐腿剥离变量，找到「调用事实塌成全 NULL」的最小开关：

  S1  gen12 去掉 call_ct 表达式（IF(...call_headers...)），四列 metadata 直取
      → 塌 = 表达式消费是开关；绿 = 继续
  S2  S1 + lookup/sink 去掉 ROW/ARRAY 宽列（只留 6 键标量 + 四列 metadata）
      → 塌 = 宽表形态是开关；绿 = 继续
  S3  S2 + 源 VALUES → datagen bounded、单键等值（≈已证绿的七腿形态）
      → 塌 = INSERT INTO print 链是开关；绿 = 前序叠加均绿，开关在更细组合

每腿独立 GW 会话；print 行从 TM 日志 grep（按腿的哨兵字面量区分）。
"""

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
TM_OUT_GLOB = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.out"
TM_LOG = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.log"

META_COLS = (
    "call_error_string STRING METADATA FROM 'error-string' VIRTUAL,"
    "call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
    "call_headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,"
    "call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL"
)

WIDE_COLS = (
    "root_asset_id STRING,"
    "root_file_id BIGINT,"
    "bucket STRING,"
    "object_key STRING,"
    "file_name STRING,"
    "byte_size BIGINT,"
    "root ROW<asset_id STRING, file_id BIGINT, name STRING, bucket STRING, object_key STRING,"
    "         type STRING, unpacked BOOLEAN, parse_path STRING, status STRING,"
    "         error_kind STRING, error_detail STRING>,"
    "members ARRAY<ROW<id STRING, path STRING, path_hash STRING, depth INT, parent_member_id STRING,"
    "                  kind STRING, status STRING, error_kind STRING, error_detail STRING,"
    "                  derived_key STRING, s3_etag STRING, s3_uri STRING, size_bytes BIGINT,"
    "                  parse_path STRING>>,"
    "counts ROW<scanned_archive INT, extracted INT, uploaded INT, failed INT,"
    "           skipped_junk INT, skipped_depth INT, skipped_not_archive INT>,"
)

WIDE_WITH = (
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


def sentinel_leg(leg_tag, wide, expr):
    """生成一条减法腿：wide=False → 6 键标量窄表；expr=False → 四列直取。"""
    lookup_cols = (WIDE_COLS if wide else "") + META_COLS
    sink_extra = (
        ",\n  root ROW<asset_id STRING, file_id BIGINT>,"
        "\n  members ARRAY<ROW<x STRING>>,"
        "\n  counts ROW<a INT>"
        if wide
        else ""
    )
    join_cols = (
        ("a.asset_id, a.file_id, a.bucket, a.object_key, a.file_name, a.byte_size,")
        if wide
        else ("a.asset_id,")
    )
    on_clause = (
        "ON a.asset_id = l.root_asset_id"
        " AND a.file_id = l.root_file_id"
        " AND a.bucket = l.bucket"
        " AND a.object_key = l.object_key"
        " AND a.file_name = l.file_name"
        " AND a.byte_size = l.byte_size"
        if wide
        else "ON a.asset_id = l.root_asset_id"
    )
    project = (
        f"'{leg_tag}' AS sentinel, l.root_asset_id, l.root, l.members, l.counts,"
        if wide
        else f"'{leg_tag}' AS sentinel, l.root_asset_id,"
    )
    meta_project = (
        "l.call_error_string, l.call_status_code, l.call_completion_state,"
        " IF(l.call_headers IS NULL OR l.call_headers['content-type'] IS NULL,"
        " CAST(NULL AS STRING), l.call_headers['content-type'][1]) AS call_ct"
        if expr
        else "l.call_error_string, l.call_status_code, l.call_headers, l.call_completion_state"
    )
    src_cols = (
        "tt.asset_id, tt.file_id, tt.bucket, tt.object_key, tt.file_name, tt.byte_size,"
        if wide
        else "tt.asset_id,"
    )
    values = (
        "FROM (VALUES ('probe-bisect', CAST(-1 AS BIGINT), 'dict-docs',"
        " '2026/11/19/probe-bisect.zip', 'probe-bisect.zip', CAST(187 AS BIGINT)))"
        " AS tt (asset_id, file_id, bucket, object_key, file_name, byte_size)"
        if wide
        else "FROM (VALUES ('probe-bisect')) AS tt (asset_id)"
    )
    sink_cols = "sentinel STRING" + (
        ",\n  root_asset_id STRING,"
        "\n  root ROW<asset_id STRING, file_id BIGINT, name STRING, bucket STRING, object_key STRING,"
        "\n           type STRING, unpacked BOOLEAN, parse_path STRING, status STRING,"
        "\n           error_kind STRING, error_detail STRING>,"
        "\n  members ARRAY<ROW<id STRING, path STRING, path_hash STRING, depth INT, parent_member_id STRING,"
        "\n                    kind STRING, status STRING, error_kind STRING, error_detail STRING,"
        "\n                    derived_key STRING, s3_etag STRING, s3_uri STRING, size_bytes BIGINT,"
        "\n                    parse_path STRING>>,"
        "\n  counts ROW<scanned_archive INT, extracted INT, uploaded INT, failed INT,"
        "\n             skipped_junk INT, skipped_depth INT, skipped_not_archive INT>"
        if wide
        else ",\n  root_asset_id STRING"
    )

    return f"""
SET 'execution.runtime-mode' = 'streaming';
SET 'pipeline.name' = 'probe-bisect-{leg_tag}';
SET 'table.exec.resource.default-parallelism' = '1';

CREATE TEMPORARY TABLE print_probe_out (
  {sink_cols},
  call_error_string STRING,
  call_status_code INT,
  call_completion_state STRING,
  call_ct STRING
) WITH ('connector' = 'print');

CREATE TEMPORARY TABLE shape_lookup (
  {lookup_cols}
{WIDE_WITH}

CREATE TEMPORARY VIEW probe_src AS
SELECT {src_cols}
       PROCTIME() AS proc_time
{values};

INSERT INTO print_probe_out
SELECT {project}
       {meta_project}
FROM probe_src a
LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l
  {on_clause};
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


def submit_insert(gw, sql):
    st, body = http_json("POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": sql})
    handle = unwrap(body, "operationHandle")
    if not isinstance(handle, str) or not handle:
        raise RuntimeError(f"INSERT 提交失败: HTTP {st} body={body}")
    return handle


def grep_lines(pattern):
    hits = []
    for path in (TM_OUT_GLOB, TM_LOG):
        try:
            out = subprocess.run(
                ["grep", "-h", pattern, path], capture_output=True, text=True, timeout=15
            ).stdout
            hits.extend(l for l in out.splitlines() if l.strip())
        except Exception:
            pass
    return hits


LEGS = [
    ("S1", True, True),   # gen12 保真减法第一步：仍宽表 + 表达式（等价原文，验证可重复触发）
    ("S1b", True, False),  # 宽表 + 四列直取（去表达式）
    ("S2", False, True),   # 窄表（6键→1键标量）+ 表达式
    ("S3", False, False),  # 窄表 + 四列直取
]


def main():
    server = ThreadingHTTPServer(("127.0.0.1", STUB_PORT), EmptyStub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    from probe_http_lookup_metadata import Gateway as Gw, unwrap as _u  # noqa

    result = {"verdict": {}, "error": None}
    try:
        for tag, wide, expr in LEGS:
            gw = Gw(GW)
            gw.open()
            stmts, cur = [], []
            for line in sentinel_leg(tag, wide, expr).splitlines():
                s = line.strip()
                if not s or s.startswith("--"):
                    continue
                cur.append(line)
                if s.endswith(";"):
                    stmts.append("\n".join(cur).strip())
                    cur = []
            for stmt in stmts:
                if stmt.upper().startswith("INSERT"):
                    submit_insert(gw, stmt)
                else:
                    gw.run(stmt)
            time.sleep(22)
            rows = [l for l in grep_lines(f"'{tag}'") if tag in l and "null" in l.lower()]
            has_facts = any(("200" in l or "SUCCESS" in l) for l in rows)
            result["verdict"][tag] = (
                "FACTS_VISIBLE" if has_facts else ("ALL_NULL" if rows else "NO_ROW")
            )
            print(f"[{tag}] wide={wide} expr={expr} -> {result['verdict'][tag]}", file=sys.stderr)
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
