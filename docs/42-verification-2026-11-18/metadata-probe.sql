-- metadata-probe.sql — HTTP lookup 失败 metadata 通道 42 探针（2026-11-18）
-- 配套 probe_http_lookup_metadata.py 使用；本文件不含任何生产端点与凭据。
-- 四条腿全部打在探针脚本内置的本机 stub 服务（127.0.0.1:8089）上，与生产服务零共享：
--   A = 500 + JSON 错误体   → 预期 HTTP_ERROR_STATUS + statusCode=500 + errStr 含错误体
--   B = 200 + 坏 JSON       → 预期 UNABLE_TO_DESERIALIZE_RESPONSE + statusCode=200 + errStr=原始响应体
--   C = 连接拒绝（端口 9999）→ 预期 EXCEPTION + statusCode=NULL + errStr=连接异常文本（作业不炸）
--   D = 200 + 合法 JSON     → 预期 SUCCESS + statusCode=200 + errStr=NULL（正常路径无污染）
-- 判读标准与验收登记见同目录 README.md。

SET 'pipeline.name' = 'probe-metadata-http-lookup';
SET 'parallelism.default' = '1';
SET 'table.exec.async-lookup.timeout' = '60 s';

-- 有界 datagen 源：4 行（id 1..4），发完作业自然 FINISHED，探针无需 checkpoint。
CREATE TEMPORARY TABLE orders (
  id STRING,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '2',
  'number-of-rows' = '4',
  'fields.id.kind' = 'sequence',
  'fields.id.start' = '1',
  'fields.id.end' = '4'
);

-- 公共连接器参数说明（与生产盘点 DDL 同口径，探针收紧为探针量级）：
--   lookup.max-retries = 0        —— 探针零重试，失败立刻进 metadata，不放大时延
--   continue-on-error = true      —— metadata 留痕的前提；false 时异常直接炸作业
--   request.timeout 裸整数 ms     —— 带单位在部分版本会 NumberFormatException
--   不设置 ignored-response-codes —— 默认无忽略码；生产纪律：5xx/504 永不入清单

-- A：500 + JSON 错误体（非 2xx 可查）
CREATE TEMPORARY TABLE probe_a (
  id STRING,
  errStr STRING METADATA FROM 'error-string',
  statusCode INT METADATA FROM 'http-status-code',
  completionState STRING METADATA FROM 'http-completion-state'
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'url' = 'http://127.0.0.1:8089/probe-a',
  'lookup-method' = 'POST',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.connection.timeout' = '5 s',
  'http.source.lookup.request.timeout' = '30000',
  'lookup.max-retries' = '0',
  'http.source.lookup.continue-on-error' = 'true'
);

-- B：200 + 坏 JSON（坏响应可查）
CREATE TEMPORARY TABLE probe_b (
  id STRING,
  errStr STRING METADATA FROM 'error-string',
  statusCode INT METADATA FROM 'http-status-code',
  completionState STRING METADATA FROM 'http-completion-state'
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'url' = 'http://127.0.0.1:8089/probe-b',
  'lookup-method' = 'POST',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.connection.timeout' = '5 s',
  'http.source.lookup.request.timeout' = '30000',
  'lookup.max-retries' = '0',
  'http.source.lookup.continue-on-error' = 'true'
);

-- C：连接拒绝（不可达显式留痕，作业不炸不重启循环）
CREATE TEMPORARY TABLE probe_c (
  id STRING,
  errStr STRING METADATA FROM 'error-string',
  statusCode INT METADATA FROM 'http-status-code',
  completionState STRING METADATA FROM 'http-completion-state'
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'url' = 'http://127.0.0.1:9999/probe-c',
  'lookup-method' = 'POST',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.connection.timeout' = '5 s',
  'http.source.lookup.request.timeout' = '30000',
  'lookup.max-retries' = '0',
  'http.source.lookup.continue-on-error' = 'true'
);

-- D：200 + 合法 JSON（正常路径无污染 + headers 元数据 + join-key 回填）
-- 响应体不带 id 字段 → 产出行 id 列应由 keyRow 回填（连接器 null 回填路径一并验证）。
CREATE TEMPORARY TABLE probe_d (
  id STRING,
  errStr STRING METADATA FROM 'error-string',
  statusCode INT METADATA FROM 'http-status-code',
  headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers',
  completionState STRING METADATA FROM 'http-completion-state'
) WITH (
  'connector' = 'http',
  'format' = 'json',
  'url' = 'http://127.0.0.1:8089/probe-d',
  'lookup-method' = 'POST',
  'async-polling' = 'true',
  'http.source.lookup.query-creator' = 'http-generic-json-query',
  'http.source.lookup.connection.timeout' = '5 s',
  'http.source.lookup.request.timeout' = '30000',
  'lookup.max-retries' = '0',
  'http.source.lookup.continue-on-error' = 'true'
);

-- 四条腿各一条流式 SELECT；探针脚本逐条取回行做分类判定，作业按名前缀清理。
SELECT 'A' AS probe, o.id AS src_id, p.errStr, p.statusCode, p.completionState
FROM orders o JOIN probe_a FOR SYSTEM_TIME AS OF o.proc_time AS p ON o.id = p.id;

SELECT 'B' AS probe, o.id AS src_id, p.errStr, p.statusCode, p.completionState
FROM orders o JOIN probe_b FOR SYSTEM_TIME AS OF o.proc_time AS p ON o.id = p.id;

SELECT 'C' AS probe, o.id AS src_id, p.errStr, p.statusCode, p.completionState
FROM orders o JOIN probe_c FOR SYSTEM_TIME AS OF o.proc_time AS p ON o.id = p.id;

SELECT 'D' AS probe, o.id AS src_id, p.id AS lk_id, p.errStr, p.statusCode, p.headers, p.completionState
FROM orders o JOIN probe_d FOR SYSTEM_TIME AS OF o.proc_time AS p ON o.id = p.id;
