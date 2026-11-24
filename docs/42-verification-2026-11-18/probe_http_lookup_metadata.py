#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""probe_http_lookup_metadata.py — HTTP lookup 失败 metadata 通道 42 探针（2026-11-18）。

在 cmtt-dict-42 节点上运行（python3 直跑，仅标准库；放 /root/probe/ 之类干净目录，
避免 /tmp 与标准库撞名遮蔽）。动作序列：

  1. 内置 stub 服务起在 127.0.0.1:<port>（探针专属，不触任何真实服务；
     TM 与本脚本同机，127.0.0.1 可达）。
  2. 直连 SQL Gateway REST（裸字符串句柄兼容）开 会话 → SET/DDL → 四条腿 SELECT。
  3. 每条 SELECT 流式翻页取回行（凑满期望行数或超时），按判读表分类判定。
  4. 清理：cancel 全部 probe-metadata* 作业（探针无 checkpoint，PATCH cancel 安全）、
     关会话、停 stub 服务。
  5. 输出判定 JSON 到 stdout。

用法：
  python3 probe_http_lookup_metadata.py [--gwbase http://127.0.0.1:8083]
      [--rest http://127.0.0.1:8081] [--wiremock-port 8089] [--sql metadata-probe.sql]
      [--rows-per-probe 4] [--deadline 90] [--check-jar <42运行jar路径>]

端点分工：--gwbase = SQL Gateway（sessions/statements/results）；--rest = Flink JM REST
（jobs/overview 与 cancel）。两者是不同端口，别混用——8081 上没有 /v1/sessions。
"""

import argparse
import hashlib
import json
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

JOB_NAME_PREFIX = "probe-metadata"

# 判读表：腿 → (statusCode, completionState, errStr 期望, errStr 必含标记)
EXPECTED = {
    "A": (500, "HTTP_ERROR_STATUS", "non-null", "probe-forced-500"),
    "B": (200, "UNABLE_TO_DESERIALIZE_RESPONSE", "non-null", "THIS-IS-NOT-JSON-PROBE-B"),
    "C": (None, "EXCEPTION", "non-null", None),
    "D": (200, "SUCCESS", None, None),
}


# ---------------------------------------------------------------- stub 服务
class StubHandler(BaseHTTPRequestHandler):
    """探针专用 stub：三条腿 + 健康检查。不做请求体校验（无需）。"""

    def log_message(self, *args):  # 静默访问日志
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(n) if n else None
        if self.path == "/probe-a":
            self._send(500, '{"error":"probe-forced-500"}')
        elif self.path == "/probe-b":
            self._send(200, "THIS-IS-NOT-JSON-PROBE-B")
        elif self.path == "/probe-d":
            # 不带 id 字段：验证连接器对 join key 的 null 回填
            self._send(200, '{"detail":{"company":"probe-ok","balance":"42.00"}}')
        else:
            self._send(404, '{"error":"no-such-probe"}')

    def do_GET(self):
        if self.path == "/__admin/health":
            self._send(200, '{"status":"ok"}')
        else:
            self._send(404, "{}")

    def _send(self, code, text):
        data = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


# ---------------------------------------------------------------- REST 基元
def http_json(method, url, body=None, timeout=30):
    req = urllib.request.Request(
        url,
        method=method,
        data=json.dumps(body).encode("utf-8") if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
            return resp.status, (json.loads(raw) if raw.strip() else None)
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            return e.code, (json.loads(raw) if raw.strip() else None)
        except json.JSONDecodeError:
            return e.code, {"_raw": raw}
    except Exception as e:  # 连接类失败原样上抛给调用方归类
        raise


def unwrap(value, key):
    """SQLGW 兼容：句柄/状态可能是裸字符串，也可能是 {key: ...}。"""
    if isinstance(value, dict):
        return value.get(key)
    return value


# ---------------------------------------------------------------- 语句切分
def split_statements(sql_text):
    """引号感知（'' 转义）+ -- 行注释剔除的分语句。探针 SQL 无 BEGIN/END 块。"""
    out, buf, i, n = [], [], 0, len(sql_text)
    in_quote = False
    while i < n:
        c = sql_text[i]
        if not in_quote and sql_text.startswith("--", i):
            j = sql_text.find("\n", i)
            i = n if j < 0 else j + 1
            continue
        if in_quote:
            buf.append(c)
            if c == "'":
                if i + 1 < n and sql_text[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_quote = False
            i += 1
            continue
        if c == "'":
            in_quote = True
            buf.append(c)
            i += 1
            continue
        if c == ";":
            stmt = "".join(buf).strip()
            buf = []
            if stmt:
                out.append(stmt)
            i += 1
            continue
        buf.append(c)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        out.append(tail)
    return out


# ---------------------------------------------------------------- Gateway 客户端
class Gateway:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.sid = None

    def open(self):
        st, body = http_json("POST", self.base + "/v1/sessions", {})
        sid = unwrap(body, "sessionHandle")
        if not isinstance(sid, str) or not sid:
            raise RuntimeError(f"openSession 失败: HTTP {st} body={body}")
        self.sid = sid

    def run(self, sql, fetch=None, deadline=None):
        """提交单条语句。fetch=None 时等 FINISHED；否则翻页取行直到凑满/超时。"""
        st, body = http_json(
            "POST", f"{self.base}/v1/sessions/{self.sid}/statements", {"statement": sql}
        )
        handle = unwrap(body, "operationHandle")
        if not isinstance(handle, str) or not handle:
            raise RuntimeError(f"submit 失败: HTTP {st} body={body}")
        if fetch is None:
            return self.wait_finished(handle)
        return self.fetch_rows(handle, fetch, deadline)

    def wait_finished(self, handle, timeout=60):
        end = time.time() + timeout
        while time.time() < end:
            st, body = http_json(
                "GET", f"{self.base}/v1/sessions/{self.sid}/operations/{handle}/status"
            )
            status = unwrap(body, "status")
            if status in ("FINISHED",):
                return status
            if status in ("ERROR", "CANCELED", "FAILED"):
                raise RuntimeError(f"语句进入 {status}（详见 GW 日志）handle={handle}")
            time.sleep(0.5)
        raise RuntimeError(f"语句超时未完成 handle={handle}")

    def fetch_rows(self, handle, want, deadline):
        rows, columns, token = [], None, "0"
        while len(rows) < want and time.time() < deadline:
            st, body = http_json(
                "GET",
                f"{self.base}/v1/sessions/{self.sid}/operations/{handle}/result/{token}",
            )
            if body is None:
                time.sleep(0.5)
                continue
            rt = body.get("resultType") or body.get("result_kind")
            results = body.get("results") or {}
            if columns is None and results.get("columns"):
                columns = [c.get("name") for c in results["columns"]]
            for d in results.get("data") or []:
                rows.append(d.get("fields"))
            nru = body.get("nextResultUri")
            if rt == "EOS":
                break
            if rt == "PAYLOAD" and nru:
                token = nru.rsplit("/result/", 1)[-1]
            elif not results.get("data"):
                time.sleep(0.5)
        return columns, rows

    def close(self):
        try:
            http_json("DELETE", f"{self.base}/v1/sessions/{self.sid}")
        except Exception:
            pass


def cancel_probe_jobs(base):
    """cancel 全部名字带 probe-metadata 前缀的作业（探针无 checkpoint，PATCH 安全）。"""
    st, body = http_json("GET", f"{base.rstrip('/')}/v1/jobs/overview")
    jobs = (body or {}).get("jobs") or []
    cancelled = []
    for j in jobs:
        name = (j.get("name") or "")
        if JOB_NAME_PREFIX in name:
            jid = j.get("jid") or j.get("id")
            state = j.get("state")
            if jid and state in ("RUNNING", "RESTARTING", " CREATED", "CREATED"):
                http_json(
                    "PATCH", f"{base.rstrip('/')}/v1/jobs/{jid}?mode=cancel", timeout=15
                )
                cancelled.append({"jid": jid, "name": name, "was": state})
    return cancelled


# ---------------------------------------------------------------- 分类判定
def classify(rows_by_probe, columns):
    report = {}
    for leg, (want_status, want_state, want_err, marker) in EXPECTED.items():
        rows = rows_by_probe.get(leg, [])
        col_idx = {name: i for i, name in enumerate(columns.get(leg) or []) if name}
        picked = []
        for fields in rows:
            row = {}
            for name in ("probe", "src_id", "lk_id", "errStr", "statusCode", "completionState"):
                if name in col_idx:
                    row[name] = fields[col_idx[name]] if col_idx[name] < len(fields) else None
            picked.append(row)
        checks = {"rows": len(picked)}
        checks["status_ok"] = all(
            r.get("statusCode") == want_status for r in picked
        ) if picked else False
        checks["state_ok"] = all(
            r.get("completionState") == want_state for r in picked
        ) if picked else False
        if want_err is None:
            checks["err_ok"] = all(r.get("errStr") in (None, "") for r in picked)
        else:
            checks["err_ok"] = all(r.get("errStr") for r in picked)
        if marker:
            checks["marker_ok"] = all(
                marker in str(r.get("errStr") or "") for r in picked
            )
        ok = (
            checks["rows"] > 0
            and checks["status_ok"]
            and checks["state_ok"]
            and checks["err_ok"]
            and checks.get("marker_ok", True)
        )
        report[leg] = {"verdict": "PASS" if ok else "FAIL", "checks": checks, "sample": picked[:2]}
    overall = all(v["verdict"] == "PASS" for v in report.values())
    return {"verdict": "PASS" if overall else "FAIL", "probes": report}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gwbase", default="http://127.0.0.1:8083", help="SQL Gateway（sessions/statements/results）")
    ap.add_argument("--rest", default="http://127.0.0.1:8081", help="Flink JM REST（jobs overview/cancel）")
    ap.add_argument("--wiremock-port", type=int, default=8089)
    ap.add_argument("--sql", default="metadata-probe.sql")
    ap.add_argument("--rows-per-probe", type=int, default=4)
    ap.add_argument("--deadline", type=int, default=90)
    ap.add_argument("--check-jar", default=None, help="42 运行 jar 路径（可选，算 sha256 入台账）")
    args = ap.parse_args()

    ledger = {}
    if args.check_jar:
        with open(args.check_jar, "rb") as f:
            ledger["check_jar_sha256"] = hashlib.sha256(f.read()).hexdigest()
            ledger["check_jar_path"] = args.check_jar

    server = ThreadingHTTPServer(("127.0.0.1", args.wiremock_port), StubHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    gw = Gateway(args.gwbase)
    result = {"verdict": "FAIL", "error": None, "cleanup": {}, "ledger": ledger}

    try:
        with open(args.sql, encoding="utf-8") as f:
            stmts = split_statements(f.read())
        gw.open()
        result["session"] = gw.sid

        selects, columns, rows_by_probe = [], {}, {}
        for stmt in stmts:
            head = re.match(r"\s*(\w+)", stmt)
            kw = head.group(1).upper() if head else ""
            if kw == "SELECT":
                selects.append(stmt)
                continue
            if kw == "SET":
                continue  # pipeline.name 由脚本按腿注入
            gw.run(stmt)  # CREATE TEMPORARY TABLE 等前置语句

        for leg, sel in zip("ABCD", selects):
            if len(selects) != 4:
                break
            # 每条腿独立作业名，便于按名清理
            gw.run(f"SET 'pipeline.name' = '{JOB_NAME_PREFIX}-{leg}';")
            cols, rows = gw.run(
                sel, fetch=args.rows_per_probe, deadline=time.time() + args.deadline
            )
            columns[leg] = cols
            rows_by_probe[leg] = rows
            print(f"[probe {leg}] rows={len(rows)} cols={cols}", file=sys.stderr)

        if len(selects) == 4:
            result.update(classify(rows_by_probe, columns))
        else:
            result["error"] = f"探针 SELECT 数量异常: {len(selects)}（期望 4）"
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
    finally:
        try:
            result["cleanup"]["jobs_cancelled"] = cancel_probe_jobs(args.rest)
        except Exception as e:
            result["cleanup"]["jobs_cancelled_error"] = str(e)
        gw.close()
        server.shutdown()

    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
