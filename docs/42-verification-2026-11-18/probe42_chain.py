#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""probe42_chain.py — 42 端全链复刻探针（与本地 Empty200MetadataChainTest 同形态）。

判定目标：同一 v3 jar、同一 DDL 形态（async-polling=true + 四列 VIRTUAL metadata +
continue-on-error + max-retries=0），42 生产链（SQLGW 编译 → plan 序列化 → TM 执行）
上候选行是否与本地 MiniCluster 行为一致。

三腿（全部 datagen bounded 4 行，作业即用即 cancel，零表落盘，print/取数走 GW 流式取回）：
  L     LEFT  JOIN /empty200 → 期望 4 行 [id,null,null,200,SUCCESS]；若 metadata 全 NULL = 42 现象
  I     INNER JOIN /empty200 → 期望 4 行候选行（本地行为）；0 行 = 42 现象（候选行未达 join）
  OK_I  INNER JOIN /ok200   → 正常路径对照，期望 4 行 [id,p-ok,null,200,SUCCESS]
"""

import json
import sys
import time

sys.path.insert(0, "/root/probe")
from probe_http_lookup_metadata import Gateway, StubHandler, cancel_probe_jobs, http_json, split_statements

GW = "http://127.0.0.1:8083"
REST = "http://127.0.0.1:8081"
JOB_PREFIX = "probe-chain"

LOOKUP_WITH = """
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'lookup-method' = 'POST',
  'url' = '{URL}',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.header.Content-Type' = 'application/json',
  'http.source.lookup.continue-on-error' = 'true',
  'lookup.max-retries' = '0',
  'http.source.lookup.request.timeout' = '30000'
);
"""

LOOKUP_DDL = (
    "CREATE TABLE http_lookup ("
    "id STRING,"
    "payload STRING,"
    "err STRING METADATA FROM 'error-string' VIRTUAL,"
    "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
    "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
    + LOOKUP_WITH
)

SOURCE_DDL = (
    "CREATE TABLE probe_src ("
    "id STRING,"
    "proc_time AS PROCTIME()"
    ") WITH ("
    "'connector'='datagen',"
    "'rows-per-second'='1',"
    "'number-of-rows'='4',"
    "'fields.id.kind'='sequence',"
    "'fields.id.start'='1',"
    "'fields.id.end'='4'"
    ");"
)


class ChainStub(StubHandler):
    """/empty200 → 200 空体；/ok200 → 200 {"id":echo,"payload":"p-ok"}；健康检查沿用。"""

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n).decode("utf-8", "replace") if n else ""
        if self.path == "/empty200":
            self._send(200, "")
        elif self.path == "/ok200":
            import re

            m = re.search(r'"id"\s*:\s*"([^"]*)"', body)
            seq = m.group(1) if m else "x"
            self._send(200, '{"id":"%s","payload":"p-ok"}' % seq)
        else:
            self._send(404, "{}")


def main():
    import threading
    from http.server import ThreadingHTTPServer

    server = ThreadingHTTPServer(("127.0.0.1", 8091), ChainStub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    result = {"verdict": "UNKNOWN", "legs": {}, "error": None}
    gw = Gateway(GW)
    try:
        gw.open()
        for ddl in (LOOKUP_DDL.replace("{URL}", "http://127.0.0.1:8091/empty200"),
                    SOURCE_DDL):
            gw.run(ddl)
        for ddl in (LOOKUP_DDL.replace("{URL}", "http://127.0.0.1:8091/ok200"),
                    SOURCE_DDL):
            # 第二张 lookup 表与源表重名——用独立名重建源
            pass
        # 为清晰起见：三腿共用一张 empty200 lookup 表；ok 腿单独建表
        gw.run(
            "CREATE TABLE http_lookup_ok ("
            "id STRING,"
            "payload STRING,"
            "err STRING METADATA FROM 'error-string' VIRTUAL,"
            "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
            "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
            + LOOKUP_WITH.replace("{URL}", "http://127.0.0.1:8091/ok200")
        )

        legs = {
            "L": "SELECT p.id AS probe_id, l.payload, l.err, l.status_code, l.completion "
                 "FROM probe_src AS p LEFT JOIN http_lookup FOR SYSTEM_TIME AS OF p.proc_time AS l "
                 "ON p.id = l.id;",
            "I": "SELECT p.id AS probe_id, l.payload, l.err, l.status_code, l.completion "
                 "FROM probe_src AS p JOIN http_lookup FOR SYSTEM_TIME AS OF p.proc_time AS l "
                 "ON p.id = l.id;",
            "OK_I": "SELECT p.id AS probe_id, l.payload, l.err, l.status_code, l.completion "
                    "FROM probe_src AS p JOIN http_lookup_ok FOR SYSTEM_TIME AS OF p.proc_time AS l "
                    "ON p.id = l.id;",
            # ---- 形态变体（逼近 doc-main gen12 探针签名：lookup 侧 8 列投影 + 单行哨兵源）----
            "V_L": "SELECT p.id AS probe_id, l.id AS lk_id, l.payload, l.extra1, l.extra2, "
                   "l.err, l.status_code, l.completion "
                   "FROM probe_src_one AS p LEFT JOIN http_lookup_wide FOR SYSTEM_TIME AS OF p.proc_time AS l "
                   "ON p.id = l.id;",
            "V_I": "SELECT p.id AS probe_id, l.id AS lk_id, l.payload, l.extra1, l.extra2, "
                   "l.err, l.status_code, l.completion "
                   "FROM probe_src_one AS p JOIN http_lookup_wide FOR SYSTEM_TIME AS OF p.proc_time AS l "
                   "ON p.id = l.id;",
            # ---- U 腿：复刻 030 生产结构（LEFT JOIN → UNNEST(members) WHERE members IS NOT NULL）----
            "U": "SELECT r.inv_key, u.m_path, u.m_pos FROM "
                 "(SELECT p.id AS inv_key, l.members, l.status_code, l.completion "
                 "FROM probe_src_one AS p LEFT JOIN http_lookup_arr FOR SYSTEM_TIME AS OF p.proc_time AS l "
                 "ON p.id = l.id) AS r "
                 "CROSS JOIN UNNEST(r.members) WITH ORDINALITY AS u (m_row, m_pos) "
                 "WHERE r.members IS NOT NULL;",
            # ---- U2 腿：同一 lookup 表直连 INNER（无 UNNEST）对照 ----
            "U2": "SELECT p.id AS probe_id, l.status_code, l.completion "
                  "FROM probe_src_one AS p JOIN http_lookup_arr FOR SYSTEM_TIME AS OF p.proc_time AS l "
                  "ON p.id = l.id;",
        }
        # U 腿：members ARRAY 列形态（030 生产结构）
        gw.run(
            "CREATE TABLE http_lookup_arr ("
            "id STRING,"
            "members ARRAY<ROW<m_path STRING, m_size BIGINT>>,"
            "err STRING METADATA FROM 'error-string' VIRTUAL,"
            "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
            "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
            + LOOKUP_WITH.replace("{URL}", "http://127.0.0.1:8091/empty200")
        )
        # 变体腿：单行源 + 8 列 lookup 表（4 物理 + 4 metadata）
        gw.run(
            "CREATE TABLE probe_src_one ("
            "id STRING,"
            "proc_time AS PROCTIME()"
            ") WITH ("
            "'connector'='datagen',"
            "'rows-per-second'='1',"
            "'number-of-rows'='1',"
            "'fields.id.kind'='sequence',"
            "'fields.id.start'='100',"
            "'fields.id.end'='100'"
            ");"
        )
        gw.run(
            "CREATE TABLE http_lookup_wide ("
            "id STRING,"
            "payload STRING,"
            "extra1 STRING,"
            "extra2 BIGINT,"
            "err STRING METADATA FROM 'error-string' VIRTUAL,"
            "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
            "hdrs MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,"
            "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
            + LOOKUP_WITH.replace("{URL}", "http://127.0.0.1:8091/empty200")
        )
        for name, sel in legs.items():
            gw.run(f"SET 'pipeline.name' = '{JOB_PREFIX}-{name}';")
            deadline = time.time() + 90
            handle = None
            st, body = http_json(
                "POST", f"{GW}/v1/sessions/{gw.sid}/statements", {"statement": sel}
            )
            from probe_http_lookup_metadata import unwrap

            handle = unwrap(body, "operationHandle")
            cols, rows = gw.fetch_rows(handle, 4, deadline)
            result["legs"][name] = {"rows": len(rows), "columns": cols, "sample": rows[:4]}
            print(f"[{name}] rows={len(rows)} sample={rows[:2]}", file=sys.stderr)
            # 取完即 cancel，防止 datagen 腿残留
            gw.run(f"SET 'pipeline.name' = '{JOB_PREFIX}-cleanup-{name}';")
        http_json("DELETE", f"{GW}/v1/sessions/{gw.sid}")
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
    finally:
        try:
            result["cleanup"] = cancel_probe_jobs_rest(REST)
        except Exception as e:
            result["cleanup_error"] = str(e)
        server.shutdown()
        result["verdict"] = (
            "LOCAL_LIKE" if _local_like(result) else ("SILENT_42" if _silent42(result) else "MIXED")
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))


def _local_like(r):
    legs = r.get("legs", {})
    return (
        legs.get("I", {}).get("rows") == 4
        and legs.get("L", {}).get("rows") == 4
        and legs.get("OK_I", {}).get("rows") == 4
        and legs.get("V_I", {}).get("rows") == 1
        and legs.get("V_L", {}).get("rows") == 1
        and legs.get("U", {}).get("rows") == 0
        and legs.get("U2", {}).get("rows") == 1
    )


def _silent42(r):
    legs = r.get("legs", {})
    return legs.get("I", {}).get("rows") == 0 and legs.get("OK_I", {}).get("rows") == 4


def cancel_probe_jobs_rest(base):
    st, body = http_json("GET", f"{base}/v1/jobs/overview")
    out = []
    for j in (body or {}).get("jobs") or []:
        if JOB_PREFIX in (j.get("name") or "") and j.get("state") in ("RUNNING", "RESTARTING"):
            http_json("PATCH", f"{base}/v1/jobs/{j['jid']}?mode=cancel", timeout=15)
            out.append({"jid": j["jid"], "name": j["name"]})
    return out


if __name__ == "__main__":
    main()
