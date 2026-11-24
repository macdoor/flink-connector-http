#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""diag_cmp.py — 比对 bisect_t45.T4[0] 与 diag ddl1 文本；逐字 diff。"""

import importlib.util
import sys

sys.path.insert(0, "/root/probe")
sys.path.insert(0, "/root/probe")


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


bisect = load("/root/probe/bisect_t45.py", "bisect_t45")
ddl_bisect = bisect.T4[0]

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
ddl_diag = "CREATE TEMPORARY TABLE shape_lookup (id STRING, " + META + WITH_SQL

print("SAME" if ddl_bisect == ddl_diag else "DIFF")
if ddl_bisect != ddl_diag:
    for i, (a, b) in enumerate(zip(ddl_bisect, ddl_diag)):
        if a != b:
            print(f"first diff at {i}: bisect={ddl_bisect[i:i+60]!r} diag={ddl_diag[i:i+60]!r}")
            break
    print(f"len bisect={len(ddl_bisect)} diag={len(ddl_diag)}")
print("--- bisect repr ---")
print(repr(ddl_bisect[:200]))
print("--- diag repr ---")
print(repr(ddl_diag[:200]))
