#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""diag_t4ddl.py — 拿 T4 CREATE 的真实编译错误（fetch result 带错误文本）。"""

import json
import sys
import time

sys.path.insert(0, "/root/probe")
from probe_http_lookup_metadata import Gateway, http_json, unwrap

META = (
    "call_error_string STRING METADATA FROM 'error-string' VIRTUAL,"
    "call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
    "call_headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,"
    "call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL"
)
WITH_SQL = (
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


def probe(gw, label, ddl):
    st, body = http_json(
        "POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": ddl}
    )
    h = unwrap(body, "operationHandle")
    time.sleep(3)
    st2, b2 = http_json("GET", f"{gw.base}/v1/sessions/{gw.sid}/operations/{h}/status")
    status = unwrap(b2, "status")
    detail = ""
    if status == "ERROR":
        st3, b3 = http_json(
            "GET", f"{gw.base}/v1/sessions/{gw.sid}/operations/{h}/result/0"
        )
        detail = json.dumps(b3, ensure_ascii=False)[:500]
    print(f"[{label}] status={status} detail={detail}", file=sys.stderr)
    return status, detail


def main():
    gw = Gateway("http://127.0.0.1:8083")
    gw.open()
    out = {}
    # 变体 1：id 单键 + 四列 metadata（T4 原意）
    ddl1 = "CREATE TEMPORARY TABLE shape_lookup (id STRING, " + META + WITH_SQL
    out["v1_singlekey"] = probe(gw, "v1", ddl1)
    # 变体 2：仅 id 单列（无 metadata）——判是否 metadata 列导致
    ddl2 = (
        "CREATE TEMPORARY TABLE shape_lookup (id STRING) WITH ("
        "'connector' = 'http', 'format' = 'json', 'url' = 'http://127.0.0.1:18099/empty', "
        "'lookup-method' = 'POST', 'async-polling' = 'true'"
        ");"
    )
    out["v2_no_meta"] = probe(gw, "v2", ddl2)
    # 变体 3：id + 一列 metadata（最小 metadata 形态）
    ddl3 = (
        "CREATE TEMPORARY TABLE shape_lookup ("
        "id STRING,"
        "call_status_code INT METADATA FROM 'http-status-code' VIRTUAL"
        + WITH_SQL
    )
    out["v3_one_meta"] = probe(gw, "v3", ddl3)
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
