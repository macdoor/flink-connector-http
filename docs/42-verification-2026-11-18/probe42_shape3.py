#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""probe42_shape3.py — gen12 形态③忠实复刻执行器（42 现场直跑原文 SQL）。

保真原则：/tmp/shape3_sentinel_probe.sql 与 /tmp/shape3_inner_probe.sql 原文逐条提交
（SET/CREATE/INSERT 原样），桩在本机 18099 POST /empty → 200 空体（同 gen12 桩）。
print 行从 TM 日志 grep 取（print sink 输出到 *.TaskManager.out / taskexecutor log）。

判读：
  SENTINEL_LEFT 行 9 列：sentinel, root_asset_id, root, members, counts,
                         call_error_string, call_status_code, call_completion_state, call_ct
  后四列含 200/SUCCESS = 调用事实可见（与本地 MiniCluster 行为一致）
  后四列全 NULL        = 42 现场 REPRODUCED → 进入下一步二分
"""

import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "/root/probe")
from probe_http_lookup_metadata import Gateway, http_json, unwrap

GW = "http://127.0.0.1:8083"
REST = "http://127.0.0.1:8081"
STUB_PORT = 18099
TM_LOG = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.log"
TM_OUT_GLOB = "/home/dict/flink-2.3.0/log/flink-dict-taskexecutor-10-cmtt-dict-42.out"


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


def submit_file(gw, path):
    """逐条提交非 INSERT 语句；INSERT 收集后由调用方真提交（作业异步跑）。"""
    stmts, cur = [], []
    for line in open(path, encoding="utf-8"):
        stripped = line.strip()
        if stripped.startswith("--") or not stripped:
            continue
        cur.append(line.rstrip("\n"))
        if stripped.endswith(";"):
            stmts.append("\n".join(cur).strip())
            cur = []
    if cur and "".join(cur).strip():
        stmts.append("\n".join(cur).strip())
    inserts = []
    for s in stmts:
        if s.upper().startswith("INSERT"):
            inserts.append(s)
            continue
        gw.run(s)
        print(f"  ok: {s.splitlines()[0][:60]}...", file=sys.stderr)
    return inserts


def submit_insert(gw, sql):
    """提交 INSERT：拿到 operation handle 即返回（作业异步执行，不 wait FINISHED）。"""
    st, body = http_json("POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": sql})
    handle = unwrap(body, "operationHandle")
    if not isinstance(handle, str) or not handle:
        raise RuntimeError(f"INSERT 提交失败: HTTP {st} body={body}")
    return handle


def grep_print_rows():
    import subprocess

    hits = []
    for path in (TM_OUT_GLOB, TM_LOG):
        try:
            out = subprocess.run(
                ["grep", "-h", "SENTINEL_LEFT\\|probe-shape-3-inner", path],
                capture_output=True,
                text=True,
                timeout=15,
            ).stdout
            hits.extend(l for l in out.splitlines() if l.strip())
        except Exception:
            pass
    return hits


def main():
    server = ThreadingHTTPServer(("127.0.0.1", STUB_PORT), EmptyStub)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    from probe_http_lookup_metadata import cancel_probe_jobs

    result = {"verdict": "UNKNOWN", "inserts": [], "print_rows": [], "error": None}
    try:
        for label, path in (
            ("sentinel", "/tmp/shape3_sentinel_probe.sql"),
            ("inner", "/tmp/shape3_inner_probe.sql"),
        ):
            print(f"=== submit {label} ===", file=sys.stderr)
            gw = Gateway(GW)  # 每腿独立会话（TEMPORARY TABLE 隔离，同 gen12 两次独立提交）
            gw.open()
            inserts = submit_file(gw, path)
            for s in inserts:
                handle = submit_insert(gw, s)
                result["inserts"].append({"leg": label, "handle": handle})
                print(f"  INSERT submitted: {handle}", file=sys.stderr)
            time.sleep(25)  # 作业启动 + print 行落盘
            try:
                http_json("DELETE", f"{gw.base}/v1/sessions/{gw.sid}")
            except Exception:
                pass
        result["print_rows"] = grep_print_rows()
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
    finally:
        try:
            result["cleanup"] = cancel_probe_jobs(REST)
        except Exception as e:
            result["cleanup_error"] = str(e)
        server.shutdown()

        rows = result.get("print_rows") or []
        sentinel_rows = [r for r in rows if "SENTINEL_LEFT" in r]
        if sentinel_rows:
            r = sentinel_rows[-1]
            has_facts = ("200" in r) or ("SUCCESS" in r)
            result["verdict"] = (
                "NOT_REPRODUCED_facts_visible"
                if has_facts
                else "REPRODUCED_all_null_print"
            )
        else:
            result["verdict"] = "NO_SENTINEL_PRINT_ROW_FOUND"
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
