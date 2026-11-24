#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""diag_stack.py — 对 ERROR 的 CREATE 拉完整错误栈（找 Caused by）。"""

import json
import sys
import time

sys.path.insert(0, "/root/probe")
from probe_http_lookup_metadata import Gateway, http_json, unwrap


def main():
    ddl = sys.argv[1]
    gw = Gateway("http://127.0.0.1:8083")
    gw.open()
    st, body = http_json(
        "POST", f"{gw.base}/v1/sessions/{gw.sid}/statements", {"statement": ddl}
    )
    h = unwrap(body, "operationHandle")
    time.sleep(3)
    st2, b2 = http_json("GET", f"{gw.base}/v1/sessions/{gw.sid}/operations/{h}/status")
    status = unwrap(b2, "status")
    print(f"status={status}", file=sys.stderr)
    if status == "ERROR":
        st3, b3 = http_json(
            "GET", f"{gw.base}/v1/sessions/{gw.sid}/operations/{h}/result/0"
        )
        text = json.dumps(b3, ensure_ascii=False)
        # 打 Caused by 与 Exception 行
        for line in text.replace("\\n", "\n").splitlines():
            if "Caused by" in line or "Exception" in line or "error" in line.lower():
                print(line[:300])
    gw.close()


if __name__ == "__main__":
    main()
