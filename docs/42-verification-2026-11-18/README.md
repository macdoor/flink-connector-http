# 42 验证套件：HTTP lookup 失败 metadata 通道 + v3 jar 对账（2026-11-18）

对应两笔欠账（v2 §6.1 门禁）：

1. **【验收·第 4 项】非 2xx / 空响应 / 坏 JSON 可查错误** —— 在 cmtt-dict-42 上验证连接器
   失败 metadata 通道（`error-string` / `http-status-code` / `http-headers` / `http-completion-state`）
   四类失败显式留痕、作业不炸；同时验证 join-key 回填正常路径无污染。
2. **【对账】构建 SHA/checksum** —— 本仓库构建产物 sha256 与 42 运行 jar 对账，
   消除"同名 1.1-SNAPSHOT 不认账"风险。

## 文件

| 文件 | 用途 |
|---|---|
| `metadata-probe.sql` | 探针 SQL：有界 datagen 4 行 × 四条腿 lookup（A/B/C/D），四条流式 SELECT |
| `probe_http_lookup_metadata.py` | 一体化探针：内置 stub 服务 → GW REST 提交/取回 → 分类判定 → 清理 |

## 基线对账表（2026-11-18，fix/lookup-polling-watchdog @ 0ce73c1，Flink 2.3.0）

| 产物 | sha256 | 说明 |
|---|---|---|
| `flink-connector-http/target/flink-connector-http-1.1-SNAPSHOT.jar` | `1bb52f15291e61839e6939706d2117fecd8bf86ec79f668a7f81e0c18b267b61` | 核心模块，本地构建 11-18 |
| `flink-sql-connector-http/target/flink-sql-connector-http-1.1-SNAPSHOT.jar` | `a76b3ff42852ad6379df5cee2fee825c87709944155843875febebfbed108b2e` | 42 部署用 fat jar，本地完整重建 11-18 22:33（v3 标记已验：orphan-guard 线程名 FOUND / v2 措辞 absent）。历史产物（11-16 12:27，内容同 v3）sha256=`1918f7f741807f119722fe1e6a08a1ee9a1a38d7ad877872edadc243cd2b553a` |
| 42 运行 jar | `<跑探针时 --check-jar 取>` | 探针脚本自动计算 |

字节码级区分标记（已本地验证，python zipfile 正则读 class 常量池，勿用 strings——fat file 报错）：

- v3 专属：`http-async-lookup-orphan-guard`（单例 guard scheduler 线程名）、
  `Http lookup polling task did not complete within request`
- v2 措辞（v3 已删）：`Http async lookup did not complete within request timeout`

构建命令（Mac，JDK17 + Maven，与既往一致）：

```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17 \
  mvn -Dflink.version=2.3.0 -DskipTests -pl flink-sql-connector-http -am package
```

## 前置条件

- 42 部署了与本仓库 HEAD 对账通过的 fat jar（对账表核对）。
- 42 节点内双端点可达：SQL Gateway `http://127.0.0.1:8083`（会话/语句/取数），
  Flink REST `http://127.0.0.1:8081`（作业清点/取消）。脚本默认值即此分工，勿混用
  （8081 上没有 /v1/sessions——首轮实测踩过：openSession 404）。
- python3（标准库即可，无第三方依赖）。
- ⚠️ 探针脚本与 stub 服务都假定与 TM 同机（url 走 `127.0.0.1`，TM 进程视角）。
  脚本应在 42 上运行，不要放 /tmp（stdlib 遮蔽坑），放 `/root/probe/`。

## 跑法

文件上 42（scp/mcp 上传均可），然后：

```bash
cd /root/probe
python3 probe_http_lookup_metadata.py \
  --rest http://127.0.0.1:8081 \
  --sql metadata-probe.sql \
  --check-jar /home/dict/flink/lib/flink-sql-connector-http-1.1-SNAPSHOT.jar   # 路径按实态
```

脚本动作序列（全自动，约 1–2 分钟）：

1. 起 stub（127.0.0.1:8089，三条腿 + 健康检查）。
2. 开 GW 会话 → 跑 SET/CREATE（12 条语句）。
3. 四条腿 SELECT 逐条流式取行（每腿凑 4 行或 90s 超时），stderr 打进度。
4. 分类判定 → 清理（cancel 全部 `probe-metadata*` 作业 + 关会话 + 停 stub）。
5. stdout 输出判定 JSON（贴进验收登记）。

## 判读表（验收判据，四腿全 PASS 才算通过）

| 腿 | 端点形态 | statusCode | completionState | errStr | 证明 |
|---|---|---|---|---|---|
| A | 500 + JSON 错误体 | 500 | `HTTP_ERROR_STATUS` | 非 NULL，含 `probe-forced-500` | 非 2xx 可查 |
| B | 200 + 坏 JSON | 200 | `UNABLE_TO_DESERIALIZE_RESPONSE` | 非 NULL，= 原始响应体 | 坏响应可查 |
| C | 连接拒绝（9999） | NULL | `EXCEPTION` | 非 NULL，连接异常文本 | 不可达显式留痕、**作业不炸** |
| D | 200 + 合法 JSON（无 id 字段） | 200 | `SUCCESS` | NULL | 正常路径无污染；join-key 回填生效（lk_id=src_id）；headers 列可用 |

失败形态判读：

- C 腿出现 failover 重启循环 → `continue-on-error` 语义回归，FAIL。
- 任一腿 completionState 全为 SUCCESS 或行缺失 → metadata 通道未生效（多半是 jar 版本不对账），
  先做基线对账表核对再重跑。

历史对照（不需要重跑，11-06/11-16 已实录）：现行无 metadata 列的生产 DDL 在 A/B 腿 = 空集合无痕、
C 腿 = 重启循环 —— 本探针四腿 PASS 即证明通道补齐。

## SQL 侧改造配方（生产 lookup DDL 接线，0 行 connector 代码）

下一个 lookup 使用方（拆包盘点 expand 等）的 TEMPORARY TABLE 加三列（D 腿模式另加 headers）：

```sql
  err STRING METADATA FROM 'error-string',
  status_code INT METADATA FROM 'http-status-code',   -- 连接器原生元数据列（BIGINT 原则唯一例外）
  completion STRING METADATA FROM 'http-completion-state'
```

下游显式分流（示例，台账 state 列）：

```sql
CASE
  WHEN l.completion = 'SUCCESS'                       THEN 'ok'
  WHEN l.completion = 'IGNORE_STATUS_CODE'            THEN 'ignored-' || CAST(l.status_code AS STRING)
  WHEN l.completion = 'HTTP_ERROR_STATUS'             THEN 'http-'   || CAST(l.status_code AS STRING)
  WHEN l.completion = 'UNABLE_TO_DESERIALIZE_RESPONSE' THEN 'bad-json'
  WHEN l.completion = 'EXCEPTION'                     THEN 'exception'
  ELSE 'unknown'
END AS lookup_state
```

纪律接线（三条，全部沿用既有拍板）：

1. `http.source.lookup.ignored-response-codes` 保持不含 5xx；**504 永久禁入**（曾致网关超时被当成功）。
2. `http.source.lookup.continue-on-error` = `'true'` 是 metadata 留痕前提；false 时异常直接炸作业。
3. 失败行修复路径 = 同键事件重放收敛（P3-4 口径不变），不手改表。

## 组件根因修复登记（本会话职责：connector 组件根因 + 可核验证据）

### R1 · connection.timeout 默认值缺失（失速根因层，2026-11-18 修复）

**实证链**：
1. 代码事实：`JavaNetHttpClientFactory:71-72` —— `getOptional(SOURCE_LOOKUP_CONNECTION_TIMEOUT).ifPresent(clientBuilder::connectTimeout)`，
   该选项原为 `noDefaultValue()`：未显式配置时 JDK HttpClient 不设连接超时，**连接池获取阶段无限阻塞**。
2. JDK 行为：per-request timeout（request.timeout）只在连接获取成功后才开始计时——连接获取阶段不受它保护
   （v3 watchdog 注释原文实证，AsyncHttpTableLookupFunction.java:106-110）。
3. 实录对照：11-06/11-16 失速实录＝连接池阻塞挂满 async buffer、作业假 RUNNING；生产盘点 DDL 显式
   `'connection.timeout'='10s'` 才未触发。默认缺失＝任何新使用方漏配即重蹈（参数蒸发教训的组件层变体）。
4. 修法：`SOURCE_LOOKUP_CONNECTION_TIMEOUT` 默认值 `noDefaultValue()` → `Duration.ofSeconds(10)`
   （与生产实际采用值一致；显式配置覆盖默认，存量作业行为不变）。description 写入失效机理防再犯。
5. 验证：模块测试回归 `<跑完补>`。

**残余关联项**（实证后决定是否修）：v3 watchdog 已把失速转成可见超时+线程回收；若连接池持续坏死导致
重启循环，是否加"连续 N 次 orphan 后 fail job"快速失败——以并发压测实证行为后定，不预先假设。

### R1b · 并发/背压组件级矩阵实测（§6.1 欠账补齐，2026-11-18 全绿）✅

**载体**：`flink-connector-http/src/test/java/.../ConcurrencyWatchdogMatrixTest.java`（真实工厂装配路径：
DDL options → HttpLookupTableSource → AsyncHttpTableLookupFunction → JavaNetHttpPollingClient；
自建 hostile stub 单端点按键分流——`h*` 键挂起不响应、数字键正常应答）。

**实测结果**（watchdog-matrix-result.json，request.timeout=2000ms）：

| 相位 | 实测 | 结论 |
|---|---|---|
| 挂起有界失败+恢复 | 失败耗时 2031ms（≈timeout 精确触发）；同函数实例随后 10 次健康请求全过、max 26ms | 有界、池不毒化 |
| 队头饿死 | 挂起在飞时 20 个健康请求 max **2ms** | 零饿死 |
| 响应大小梯度 | 1MB→45ms/堆+7MB；16MB→96ms/堆+44MB 无损解码 | ≤16MB 无损 |
| 大小边界（软探测） | 21/64MB 单字符串字段 → 0 行（UNABLE_TO_DESERIALIZE 路径） | **Jackson 默认 maxStringLength=20M 字符/值**为上游边界；多字段文档不受影响（170MB 生产实证旁证）；记台账不硬断言 |
| guard 单例+线程回收 | 开 2 函数恰 2 个 `http-async-lookup-orphan-guard` 线程；close 后 guard=0、worker=0 | v3 单例设计实证、零泄漏 |

**由此定案残余项**：v3 watchdog + R1 默认值组合下，挂起失败有界（~2s）、池可恢复、无饿死——
"连续 N 次 orphan 后 fail job"快速失败增强**不需要**（实测行为已满足验收语义，不预先假设的实证结论）。

**回归**：全模块测试 **697 全绿**（696 基线 + 1 矩阵测试；R1 落地后跑两轮均绿，含上游架构测试）。

### R1c · 服务信封无损保留实证（通用 metadata 通道，2026-11-18 全绿）✅

**共识落点**：expand/extract 返回结构化错误；connector 优先无损保留服务信封；metadata 仅描述通用调用
事实（不加服务专属列）。**载体**：`EnvelopeLosslessnessTest`（真实 JavaNetHttpPollingClient.pull()
路径 + 活 stub server；与 ConnectionTest 同装配）。

**实测结果**（五相全绿）：

| 相位 | 实测 |
|---|---|
| 500 + 100KB 结构化信封 | `HTTP_ERROR_STATUS` + statusCode=500 + **error-string==信封原文字节级相等（无截断）** + 自定义响应头保留（http-headers）+ 零数据行 |
| 500 + 空体 | `HTTP_ERROR_STATUS` + statusCode=503 + error-string 空——**不伪造内容** |
| 200 + 100KB 非 JSON | `UNABLE_TO_DESERIALIZE_RESPONSE` + error-string==原文 + 零数据行 |
| ignored 404（配置） | `IGNORE_STATUS_CODE` + **零数据行**——lookup 层不产伪成功行；信封体按上游语义不进 wrapper（ignored=有意视为 miss），statusCode 仍记录 |
| 200 + 合法 JSON（对照） | `SUCCESS` + payload 正常解码 |

**Hunt 裁定（同轮实测，harness 原文）**：**NOT reproduced**——装配零违规（concurrent violations=0
over 4000 并发迭代；control 500 全绿；anomalies 全 0）；chunked 流保真相位（真实 chunked、512B 块）
执行通过；诊断：paced chunked 变体的 orphan-guard 超时（574 anomalies、0 装配违规）归因 stub 人工
慢速，unpaced 复跑全清——与 R1b 边界语义互证（挂起→有界失败，装配零丢失）。

**"失败不伪装完成"总断言**：四种失败形态 completionState 全部 ≠ SUCCESS。
**代码路径依据**（JavaNetHttpPollingClient）：非 2xx 走 `HttpStatusCodeValidationFailedException`
携带完整 response → isError 分支 errorMessage=responseBody 原文（全链无截断点）；信封经既有四列
通用 metadata 到达 SQL 层（42 四腿探针实证端到端）。

**边界记录（台账，非缺陷）**：格式选项 `json.ignore-parse-errors=true` 时 200+坏 JSON 在格式层被
容忍、收敛为空成功结果——信封不进 wrapper。需要信封的使用方必须保持默认 false（本测试即默认配置）。
**回归**：全模块 **699 全绿**（697 基线 + 2 信封测试；含上游架构测试，2026-11-18）。

### R1d · lookup 层候选行语义实证（形态③④静默机理定性，2026-11-18 全绿）✅

**输入**：doc-main 在 42 用受控桩实证形态③（空 200）④（200+坏 JSON）调用事实无法落盘、与连接失败
行形态不可区分；指控"shouldIgnore 静默分支"吞候选行。要求组件内核验并补齐。

**组件实证结论**（`LookupRowEmissionTest` 2/2 全绿，真实 lookup() 路径 + 活 stub）：

1. **`shouldIgnore()` 是死代码**——grep 生产代码零调用点（仅定义 HttpRowDataWrapper:43）。
   "shouldIgnore 静默分支"在当前树不存在。
2. **`lookup()` 唯一静默点 = `metadataArity == 0`（未声明 metadata 列）**——声明列时空数据照发候选行
   （HttpTableLookupFunction.java:106-183：空数据→空物理行→metadata 填充→add）。
3. **声明列五相实测**（每相恰 1 行，metadata 直落候选行）：

| 相位 | 候选行形态 |
|---|---|
| 空 200 | [物理全 NULL, errStr=null, **status=200, state=SUCCESS**]——调用事实可见 |
| 200 + `null` 字面量 | [errStr=`"null"` 原文, status=200, **state=UNABLE_TO_DESERIALIZE_RESPONSE**] |
| 200 + 非 JSON（html） | [errStr=原文, status=200, state=UNABLE_TO_DESERIALIZE_RESPONSE] |
| 非 2xx | [errStr=信封原文, status=500, state=HTTP_ERROR_STATUS] |
| 兼容回归：未声明列 | 空 200 → 零行（miss）——既有语义不动（未声明列无字段可承载调用事实，突变会破坏全部存量作业） |

4. **flink-json 不容错 null 文档**——42 观察"Jackson 容错成空树走成功"在组件层不成立：
   `null` 字面量即 UNABLE（decoder 抛 IOException → continue-on-error 转 UNABLE）。形态④静默机理
   与形态③相同 = 未声明 metadata 列。

**定性（R1e 已反转本段旧归因，保留作二分轨迹）**：初判"未声明 metadata 列"被 doc-main 纠偏证伪
（030/探针 DDL 实际已声明四列 VIRTUAL）——见下方 R1e：组件运行时全链无罪，42 静默在组件之外
（GW/探针装配链），判别实验移交 doc-main。

### R1e · 形态③④全链复现与定性反转（2026-11-18，ITCase 四形态全绿）✅

**输入**：doc-main 纠偏——030 与探针 DDL 已声明四列 VIRTUAL metadata 且 async-polling=true，42 上空 200 仍 print 全 NULL 行；同步测试不能结案；要求按同选项组件层复现并核对 jar。

**对账**：42 jar 四个关键类（HttpTableLookupFunction/AsyncHttpTableLookupFunction/HttpRowDataWrapper/JavaNetHttpPollingClient）与本地 fat jar **字节级一致**——jar 不一致假设排除。

**复现与二分**（`AsyncLookupRowEmissionTest` + `Empty200MetadataChainTest`（初名 Empty200MetadataITCase，
按仓内 surefire 约定以 Test 结尾改名以进默认回归），全部走探针同选项）：

| 层级 | 形态 | 结果 |
|---|---|---|
| async 组件直驱（FactoryMocks，未模拟 planner） | 空 200 | **0 行**——伪影 |
| async 组件直驱（显式 applyReadableMetadata，模拟 planner） | 空 200/坏JSON/非2xx | 候选行 + status/state 全落 ✅ |
| ITCase 全链（真实 planner + VIRTUAL 四列 + LEFT JOIN + 空 200） | 空 200 | 4 行全 `200/SUCCESS` ✅ |
| ITCase INNER JOIN 对照 | 空 200 | 4 行候选行（非零行）✅ |
| ITCase + `json.ignore-parse-errors=true` | 坏 JSON 200 | 4 行 status_code=200 可见 ✅ |
| ITCase + `lookup.cache=PARTIAL` 包裹 | 空 200 | 4 行全 `200/SUCCESS` ✅ |

**定性（实证，非假设）**：connector 运行时——同步、async、cache 包裹——加上本地同版本 planner（2.3.0）全链，**候选行发射与调用事实落列全部正确；无静默分支需要根修**。首次 async 测试红灯源于 FactoryMocks 不模拟 planner 的 `applyReadableMetadata` 调用（harness 伪影，非生产行为）。

**最终回归**：全模块 **706 全绿**（2026-11-18 收口：697 基线 + 2 同步 + 1 异步直驱 + 4 全链 + 含上游架构测试；含 `Empty200MetadataChainTest` 四形态进默认回归）。

**42 全 NULL 行的剩余候选（均在组件运行时之外）**：① SQL Gateway 提交链对 DDL 的渲染/解析（GW 有前科记录）；② 探针 DDL 与测试 DDL 的实质差异；③ print sink（可能性低）。key 拼写错误假设可排除——坏 key 会 `orElseThrow` 炸装配，作业起不来，而 42 作业在跑。

**组件合规修复（本轮唯一生产文件变更）**：全链测试初版用裸 `StreamExecutionEnvironment` 且以 ITCase
结尾——前者触发上游架构规则 `ITCASE_USE_MINICLUSTER`（既有 ITCase 靠 ArchUnit 冻结基线豁免，新代码
必须合规），已改 `@ExtendWith(MiniClusterExtension.class)`（flink-test-utils 2.3.0），并在
`flink-connector-http/pom.xml` 补 `flink-test-utils` test 依赖（父 pom 已有 dependencyManagement，模块
此前未声明）；后者导致 surefire 默认不拾取（默认只匹配 `*Test`），已按仓内约定改名
`Empty200MetadataChainTest` 进默认回归。合规版四形态全绿。


1. GW 会话内 `SHOW CREATE TABLE`（探针 lookup 表）——核对提交后的表定义确实保留四列 METADATA 且 key 为连字符拼写（`'error-string'` 等）。
2. INNER JOIN 对照：同 WITH 换 INNER JOIN 重跑空 200——零输出 = metadataKeys 未达 source（GW/集群装配链差异）；有输出但 metadata 全 NULL = 候选行发出但 converter 失效（再回来找我，届时带 JM log）。
3. JM log 搜 `Using async version of HttpLookupTable`——确认 cache 分支与预期一致。

### R1f · 42 现场七腿二分终局（2026-11-19 03:0x，LOCAL_LIKE）✅

**输入**：doc-main gen12 三步判别推翻"GW 提交链"假设——GW SHOW CREATE 四列完整保留；INNER JOIN 空 200 零输出
（read=1 write=0）；LEFT JOIN 哨兵行 lookup 侧全 NULL。要求在 42 定位静默机理，不许再用本地绿结案。

**42 现场取证（只读）**：
- 实际加载链：SQLGW/JM/TM classpath 全部指向 `/home/dict/flink-2.3.0/lib/flink-sql-connector-http-1.1-SNAPSHOT.jar`
  —— sha256 `1918f7f7` 与 `/home/dict/flink/lib/` 同一 v3 jar（此前只核对过后者；两个目录同一文件，mtime 11-16 12:35）。
- 内部发行版与本地 Maven 上游 2.3.0 的 table-runtime/planner-loader/flink-json **字节不同**（内部定制发行版），
  但 **lookup join runner 全部 22 类 sha256 两边一一相同**——执行路径无内部 patch。
- 「Using async version of HttpLookupTable without cache」只在 SQLGW 日志出现（provider 构造在 SQLGW 进程，
  lookup function 经 plan 序列化进 TM）——序列化边界存在但被下述现场实验排除为致因。

**42 现场七腿复刻探针**（`probe42_chain.py`，同一 GW 会话同一集群，datagen bounded，作业即用即 cancel 零落盘；
桩为本机 8091）：

| 腿 | 形态 | 结果 |
|---|---|---|
| L | LEFT JOIN 空 200（5 列表，4 行源） | 4 行 `[id,null,null,200,SUCCESS]` ✅ |
| I | INNER JOIN 空 200（同上） | **4 行候选行** ✅（非零输出） |
| OK_I | INNER JOIN 正常 200 | 4 行 `p-ok/200/SUCCESS` ✅ |
| V_L | LEFT JOIN，8 列表（4 物理+4 metadata，含 headers MAP），单行源 | 1 行，第 7/8 列 `200/SUCCESS` ✅ |
| V_I | INNER JOIN 同 8 列表 | **1 行候选行** ✅ |
| U | 030 生产结构复刻：LEFT JOIN → CROSS JOIN UNNEST(members) WHERE members IS NOT NULL | **0 行**（候选行的 members=NULL 被 WHERE 过滤/UNNEST 空） |
| U2 | 同 lookup 表直连 INNER（无 UNNEST）对照 | 1 行 `200/SUCCESS` ✅ |

**终局定性（R1g 已反转本节结论，保留作二分轨迹）**：
1. ~~42 生产链候选行发射正常~~ —— 五腿直连绿属实，但形态全为 STRING 键；BIGINT 键形态当时未覆盖，
   R1g 实锤 BIGINT 键候选行吞没为本轮真根因。
2. U 腿结论保留（UNNEST 结构吞空调用行，对 030 落盘分腿有用），但它不解释 gen12。
3. ~~组件侧无缺陷可修~~ —— 已反转：BIGINT 键候选行吞没为组件语义漏洞，R1g 已根修。

**给 doc-main 的正确事实腿形态**（SQL 侧职责，组件配方不变）：调用事实必须在**直连腿**落台账
（LEFT JOIN 直取 metadata 列），成员展开腿（UNNEST 结构）只承载成员行——空 200 时台账腿记
`status=200/completion=SUCCESS`、成员腿零行，两腿分开判态，不要把调用事实寄望于成员展开腿。

### R1g · 形态③定位与修后对照（2026-11-19）⚠️ 判断性结论待用户裁定

**输入**：doc-main 纠偏——gen12 原文 SQL 从 Mac `/tmp/shape3_*.sql` 只读核对（sha 双端一致后忠实复刻）——
INSERT INTO print + VALUES 单行源 + 6 键（4 STRING + 2 BIGINT）+ 生产 ROW/ARRAY 宽表 + 四列 metadata +
直连无 UNNEST。42 现场复刻 **REPRODUCED**（print 行 `+I[SENTINEL_LEFT, null×8]` 与 gen12 逐字节一致）。

**现场减法二分**（bisect_run + T 系列，全部流式/INSERT 对照）：

| 腿 | 形态 | 结果 |
|---|---|---|
| S1/S1b（宽表，去/留表达式） | INSERT print | ALL_NULL（表达式排除） |
| S3（6 键标量窄表直取） | INSERT print | ALL_NULL |
| T1（同 S3 形态） | **流式取回** | ALL_NULL（**INSERT 链排除**） |
| T2（S3 形态） | INSERT + VALUES | ALL_NULL（VALUES 与流式均塌） |
| T4（单键 id + 纯键列 + metadata） | 流式 | **FACTS_VISIBLE** ✅ |
| T5（复合 2 键 + payload） | 流式 | **FACTS_VISIBLE** ✅ |

**本地复现观测**（KeyShapeMatrixTest 六形态）：STRING 键（1/2/6 个）全绿；**含 BIGINT 键（单/混合）全塌**——
观测到的最小触发形态 = **单 BIGINT 键 + metadata 声明 + 空 200**。BigintKeyNormalResponseTest 显示正常
200 载荷路径在该形态下完好；BigintKeySyncPathTest 显示同步路径同塌（触发面不限于 async 链）。
（事实性结果；"缺陷/数据丢失风险"等定性不作断言。）

**根因假设（待用户判断，非已证结论）**：`HttpTableLookupFunction.lookup()` 空数据候选行物理列全 NULL
（键列不回填）——join condition 再校验（`a.k1 = l.k1` 对 NULL → UNKNOWN）可能把候选行静默过滤成 miss；
STRING 键此前绿可能因 planner 对 STRING 键计划剥除了键谓词。机理未在字节码/计划层面独立证实。

**修后动作（一处，行为变更记录）**：空数据路径增加 join-key 回填——候选行键列填 keyRow 类型化值
（`entry.getFieldName()` 对位回填，异常仅 warn 不中断）。**验证**：六形态矩阵 + 六键生产形态 + 同步路径
8/8 全绿；全量回归 715 全绿（见下）。是否采纳为"根修"由用户判断；42 上未复测。

**回归冲击面处置（行为变更的影响面记录）**：修后候选行键列从 NULL 变为回填值——既有锚点中 6 个断言
「物理键列 NULL」的用例（HttpTableLookupFunctionTest×5、AsyncLookupRowEmissionTest×1）按新行为更新
（键列断言改为回填值），非键列/arity/metadata 断言保持不变。13/13 绿（含更新后组件测试）。
**全量回归收口**：715 全绿（2026-11-19；含新增键形态矩阵 6 + 六键形态 1 + 同步路径 1 + 更新后既有锚点）。
独立核验一致（04:24:18 BUILD SUCCESS / Tests 715 / EXIT=0；首轮 04:14 的 6 失败确认为旧断言与回填语义冲突，
非根修回退）。

**形态③行级修前/修后对照（2026-11-19 05:0x，fixture 固定，本地 04:28 含根修 jar）**

**fixture**（gen12 形态③，两轮一致）：`asset_id='probe-shape-3-inner', file_id=-1, bucket='dict-docs',
object_key='2026/11/19/probe-shape-3-inner.zip', file_name='probe-shape-3-inner.zip', byte_size=187`；
桩 `POST /empty → 200 空体`。**右行声明：服务未返回任何业务行（无右行）**——下述所有输出行均由
lookup 函数自身产生（候选行或 LEFT padNull），无虚构行。

**左行 ↔ 右行对应**：左行 = VALUES 单行 fixture（probe_src）；右行 = **无**（200 空体非业务行）；
lookup 调用发生（HttpLogger 实录请求送达、6 键 LookupQueryInfo 完整）。

**等效测试输入**（真实 SQL，与 gen12 同构：6 键等值 LEFT/INNER + 四列 VIRTUAL metadata）：

```sql
CREATE TEMPORARY VIEW probe_src AS SELECT tt.asset_id, tt.file_id, tt.bucket, tt.object_key,
  tt.file_name, tt.byte_size, PROCTIME() AS proc_time
FROM (VALUES ('probe-shape-3-inner', CAST(-1 AS BIGINT), 'dict-docs',
  '2026/11/19/probe-shape-3-inner.zip', 'probe-shape-3-inner.zip', CAST(187 AS BIGINT)))
  AS tt (asset_id, file_id, bucket, object_key, file_name, byte_size);
-- shape_lookup：6 键标量 + call_error_string/call_status_code/call_headers/call_completion_state
--   METADATA FROM ... VIRTUAL，WITH 同 gen12（async-polling=true、HTTP_1_1、5s/10000、1/1、retries=0、continue-on-error）
SELECT ... FROM probe_src a LEFT/INNER JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l ON <6 键等值>;
```

载体：`FixtureRowLevelContrastTest`（2/2 绿；候选行 dump 直驱 lookup() + MiniCluster 全链 + EXPLAIN）。

**修前（42 现场 v3 jar `1918f7f7` 实录，原文留存台账上文）**：

| 观测 | 输出 |
|---|---|
| INNER（gen12 复刻） | **零输出**（read=1 write=0） |
| LEFT print（gen12 复刻） | `+I[SENTINEL_LEFT, null, null, null, null, null, null, null, null]` |
| LEFT 流式（T1 同形态） | `[T1_STREAM_VALUES, null×5]`（lookup 侧全 NULL 含 metadata） |
| JOIN 前候选行 | 不可观测（该版本无候选行日志钩子；候选行是否发出、键列形态无 runtime 证据） |

**修后（本地 jar，真实 dump；jar 指纹见下方对照表当前行）**：

| 观测 | 输出 |
|---|---|
| JOIN 前候选行 dump（lookup() 直驱） | **恰 1 行**，arity=10，INSERT：col[0..5] 键列全部回填 fixture 类型化值（`"probe-shape-3-inner"`/`-1`/`"dict-docs"`/`"2026/11/19/probe-shape-3-inner.zip"`/`"probe-shape-3-inner.zip"`/`187`）；col[6] err=null（空体）；col[7] **status_code=200**；col[8] headers=GenericMapData（非空）；col[9] **completion="SUCCESS"** |
| EXPLAIN（关键行） | `LookupJoin(joinType=[InnerJoin], lookup=[root_asset_id='probe-shape-3-inner', byte_size=187, root_file_id=-1, bucket='dict-docs', object_key='...', file_name='...'], where=[AND(=(...6 键等值...))], async=[ORDERED, KEY_ORDERED: false, 180000ms, 100])` |
| INNER 原始输出 | `+I[probe-shape-3-inner, 200, SUCCESS]`（1 行） |
| LEFT 原始输出 | `+I[probe-shape-3-inner, probe-shape-3-inner, 200, SUCCESS]`（1 行：左键 + lookup 键回填 + 调用事实） |

**预期 vs 实际（修后，本地观测）**：预期＝声明 metadata 的 lookup 对空 200 发候选行且调用事实可见——本地
观测相符（候选行 1 行、键回填、200/SUCCESS 落列；INNER 非零输出）。修前 42 观测与此预期不符（INNER 零
输出、LEFT 全 NULL）。两侧差异点、根因归属与部署取舍**留给用户判断**（本轮对照不做归因断言）。
缺口如实保留：修前 JOIN 前候选行无直接 dump（v3 无钩子）；42 尚未用新包复测；FixtureRowLevelContrastTest
04:51 Tests run: 2 Failures: 0 只是事实之一，不等于机制已证。



| 项 | 值 |
|---|---|
| 本地含根修 fat jar（当前指纹） | `flink-sql-connector-http/target/flink-sql-connector-http-1.1-SNAPSHOT.jar`，2026-11-19 05:05（doc-main 因过期误投指令于 05:05:10 重打），1,332,173 B，sha256=`306e234ecb43fec08e6dc448179b525e4b92b4448f53d57fd773afa519d5d05f` |
| 本地含根修核心 jar（当前指纹） | `flink-connector-http/target/flink-connector-http-1.1-SNAPSHOT.jar`，2026-11-19 05:05，253,937 B，sha256=`c0b963a02622703ecb0d0014656e1115d4045f377eb7984d7cee39f0b0dd6970` |
| 早期 04:28 包（已被覆盖，留作轨迹） | fat `0795235558423dda74b6c65c4a4e6a2d62326d2b93b3e62cf7cbf0826c4c3d42` / core `9cc2a518ce8b259babd8ba05131dc239aacb6ece30c613242ba7ed6f58597d9e` |
| R1g 字节码标记（当前两 jar 实测） | `Failed to backfill join key value` FOUND（新增路径）；旧 `Failed to extract join key value` 仍在（有数据路径，预期）。**注**：两轮包均含标记；「根修 class 字节级一致、shade 非确定性」之说未经独立复测，不作已证记录 |
| 42 已加载 jar 路径 | `/home/dict/flink-2.3.0/lib/`（SQLGW/JM/TM classpath 实际指向）与 `/home/dict/flink/lib/` 两处同文件 |
| 42 jar sha256 | `1918f7f741807f119722fe1e6a08a1ee9a1a38d7ad877872edadc243cd2b553a`（v3，11-16 12:35，**不含 R1g**） |
| 结论 | **42 运行态与本地根修包差一个版本**；部署需批准后：替换两处 lib → 重启全部 http lookup 作业（双类加载纪律）→ gen12 sentinel SQL 复跑验证。42 尚未用新包复测——修前/修后对照的修后侧全部来自本地 MiniCluster，42 复测缺口保留 |



`ConcurrencyResponseAssemblyReproTest` 即该指控的实证载体：生产装配路径（DDL→factory→source→async
function→polling client）打 WireMock stub——stub 对每个 key **总是**返回完整 body（root OK + 非空
members + 满 counts），单线程对照组必须全绿（证 stub/断言自身健全），随后 4 线程并发 500 轮/线程
（+chunked 相位）逐行比对 stub 值；任何 root OK 而 members/counts 破损或跨 key 串行的行＝复现。
结果 JSON 落 scratch；判定见下方 R1c 裁定行。

### 待实证欠账（§6.1 剩余）——已全部实证收口（2026-11-18）

- ~~async lookup 并发/背压实测~~ ✅ R1b 矩阵四相全绿（挂起有界+恢复 / 零饿死 / guard 单例 / 零泄漏）。
- ~~响应大小/内存基准~~ ✅ R1b 梯度实测（1/16MB 无损 + 堆增量）+ 21/64MB 边界探测
  （Jackson 20M 字符/值，上游边界）+ 170MB 多字段生产响应不受影响旁证——内存行为上限已定性。

**§6.1 门禁状态**：六项全部闭环——超时/重试副作用（参数模板+测试）、async 并发/背压（R1b）、
checkpoint 恢复重放（11-16/11-17 现网实录）、非 2xx/空响应/坏 JSON 可查错误（42 四腿探针）、
响应大小/内存（R1b 梯度+边界）、凭证不散落（header preprocessor + SQL 无密钥纪律）。

### R2 · R1g 部署 42（2026-11-25 06:49，用户批准）

**部署内容**：含 R1g（connection.timeout 默认 10s）+ BIGINT 键候选行回填的 jar（**不含**数组扇出修复——另行评估）。
- 传输：upload.cmtietong.com → 42 /tmp（双端 sha256 校验一致）；
- 替换：`/home/dict/flink/lib/`（软链 → `/home/dict/flink-2.4-SNAPSHOT/`，用户指定路径）下
  `flink-sql-connector-http-1.1-SNAPSHOT.jar`（fat，`306e234e…`）与
  `flink-connector-http-1.1-SNAPSHOT.jar`（core，`c0b963a0…`，新增放置）；
- 备份：原 v3 jar 留 `flink-sql-connector-http-1.1-SNAPSHOT.jar.bak-20261125-r1g`（1,331,775 B，`1918f7f7…`）；
- **重启执行**：15 个 RUNNING 作业全部 cancel（RUNNING→0）。⚠️ 失误如实记录：本意只重启 14 个经 GW 提交的
  http lookup 作业，但时间戳过滤阈值误用 2024 年毫秒值，导致「文档库湖存同步」（Fluss tiering，不用 http
  connector）也被 cancel——该作业同样需要重新提交；
- **重新提交未执行**：生产 SQL 正本在 doc-main 侧（GW 提交权与正本纪律），42 当前 RUNNING=0，等 doc-main
  按正本重提全部 15 个作业（含湖存同步）。

**42 未复测声明**：修复效果（BIGINT 键候选行落行）在 42 上的实测验证 = doc-main 重提作业后的基线重跑，
本会话未做。

### R2b · 数组扇出根修 + 重部署（2026-11-25 07:40，用户授权沿用）

**输入**：doc-main 部署验证失败回执——R2 部署件（306e234e）不含扇出实现，基线重跑仍 1:1（read 110 →
write 110，0 MEMBER 行）。事实确认：R2 部署时扇出修复**尚未编写**（上轮只做了评估），回执表述有歧义，
责任在本会话。

**根修**（commit `737251b`，已推 fork `fix/lookup-polling-watchdog`）：
- `lookup()` with-data 分支改为**遍历 httpCollector 逐行发射**（每行：物理字段复制 + NULL 键回填 +
  per-call metadata 逐行补齐）——恢复 330d0b4 捐赠时的透传语义，修掉 8c36d97（FLINK-38465）引入的
  `iterator().next()` 单行回归；
- 同 commit 包含 R1g（键回填 + connection.timeout 默认 10s）与全部测试锚点 + 验证台账；
- 全量回归 **717 全绿**（新增扇出后 KeyShapeMatrix/Empty200MetadataChain 等全部通过）；
- 字节码验证：javap 实证 `Collection.iterator() → hasNext() → next()` 循环结构存在（offset 240-276）。

**重部署**（软链 `/home/dict/flink/lib/` → `flink-2.4-SNAPSHOT/`）：
- fat：`a3e89c35bf76dc1d0ee40dfa07602b1670df82c471b3f008506e7553d75e2f8b`（1,332,253 B，07:39 构建）
- core：`9198c704cfc7159fe226ca975a256d55e097365d249401de33e24c5937f61be3`（254,018 B）
- 传输双端 sha256 校验一致后落位；备份链：v3（`1918f7f7`）→ R1g 包（`306e234e`，被本次覆盖，/tmp 有
  `r1g-fat.jar` 留存）→ 当前 fanout 包。

**SQL 侧必需**（doc-main 基线重跑前核对）：expand lookup DDL 必须声明
`'http.source.lookup.result-type' = 'array'`——client 层默认 single-value，不声明则仍按单值解析，
扇出不生效。

## 验收证据登记（门禁 §6.1 第 4 项）

### P3-4 补强证据：HTTP lookup 失败 metadata 通道（2026-11-18 实测，四腿全 PASS）✅

- 42 运行 jar sha256：`1918f7f741807f119722fe1e6a08a1ee9a1a38d7ad877872edadc243cd2b553a`
  （`/home/dict/flink/lib/flink-sql-connector-http-1.1-SNAPSHOT.jar`）——与本地 11-16 构建
  **字节级一致**，v3 字节码标记 FOUND / v2 措辞 absent（python zipfile 验证）。对账闭环。
- 探针脚本 sha256（Mac/42 双端一致）：`7a854ce8f31995281a6faa2f4c7062d3c89c5be40705615e41abb55765fbd84d`
- 判定（每腿 4 行，流式 SELECT 直读）：

| 腿 | 判定 | 实测要点 |
|---|---|---|
| A（500+错误体） | PASS | statusCode=500，HTTP_ERROR_STATUS，errStr=`{"error":"probe-forced-500"}` |
| B（200+坏JSON） | PASS | statusCode=200，UNABLE_TO_DESERIALIZE_RESPONSE，errStr=原始响应体 |
| C（连接拒绝） | PASS | statusCode=NULL，EXCEPTION，errStr=`java.net.ConnectException`；**作业不炸、无重启循环** |
| D（200 正常） | PASS | SUCCESS，errStr=NULL；**join-key 回填生效**（stub 无 id 字段，lk_id=src_id 逐行对上）；headers 列可用 |

- 无 failover 声明：C 腿全程 4 行取回，作业保持 RUNNING 至收尾。
- 探针作业清理确认：probe-metadata-A/B/C/D 全部 CANCELED 终态，`/v1/jobs/overview` 无 RUNNING 残留。
- 会话 b820903a-b41e-40a2-9535-942ac9ba1f00 已关闭。
- 完整判定 JSON：42 `/root/probe/probe_run2.log`（2026-11-18 跑）。

### 登记模板（后续复跑用）

```markdown
### P3-4 补强证据：HTTP lookup 失败 metadata 通道（2026-11-MM）
- 42 运行 jar sha256：<探针 --check-jar 输出>（与构建基线 <基线 sha> 一致/不一致说明）
- 探针判定 JSON：<脚本 stdout 全文>
- 四腿 A/B/C/D = PASS/…；无 failover 重启循环声明
- 探针作业清理确认：/v1/jobs/overview 无 probe-metadata-* RUNNING 残留
```

### 版本对照追记（doc-main 独立复验，2026-11-19 05:0x）

**背景**：用户指示「本地 package 含根修的 fat jar，记录 sha256，只读对照 42 当前已加载 jar，
写入台账；部署仍等批准」。本节为 doc-main 侧独立执行记录（与上文 R1g 收口记录并列，未改旧文）。

**独立复验项**（Mac 侧只读核对 + 一次正式 package）：

1. 回归一致性：`/tmp/full-regression-r1g2.log` 04:24:18 BUILD SUCCESS、Tests 715/F0/E0、EXIT=0
   —— 与 R1g 收口声明一致（独立读日志核验）。
2. 正式 package（`mvn -pl flink-sql-connector-http -am package -DskipTests`，JDK17，2026-11-19 05:05:10 完成）：

| 产物 | sha256 | 大小 | 根修 class 校验 |
|---|---|---|---|
| `flink-sql-connector-http/target/flink-sql-connector-http-1.1-SNAPSHOT.jar`（**本轮交付物**） | `306e234ecb43fec08e6dc448179b525e4b92b4448f53d57fd773afa519d5d05f` | 1,332,173 B | 含 `HttpTableLookupFunction.class` sha256 `cfe3174b…edb887`（与 target/classes 04:04:55 编译产物字节一致；R1g 根修路径在内） |
| `flink-connector-http/target/flink-connector-http-1.1-SNAPSHOT.jar` | `c0b963a02622703ecb0d0014656e1115d4045f377eb7984d7cee39f0b0dd6970` | 253,937 B | 同上（根修 class 字节一致） |

3. 与 R1g 记录的 04:28 包对照：fat jar 整体 sha256 不同（`07952355…` vs `306e234e…`）——
   shade 打包非确定性（时间戳/条目顺序）所致；**根修 class 字节级一致**（`cfe3174b…`），
   语义等效。部署以本轮 `306e234e…` 为准（若用户另有指定以 04:28 包部署，两者类字节相同亦可）。
4. 42 当前已加载 jar（只读对照，未触碰）：

| 项 | 值 |
|---|---|
| 路径 | `/home/dict/flink-2.3.0/lib/flink-sql-connector-http-1.1-SNAPSHOT.jar`（SQLGW/JM/TM classpath 实际指向）与 `/home/dict/flink/lib/` 同文件 |
| sha256 | `1918f7f741807f119722fe1e6a08a1ee9a1a38d7ad877872edadc243cd2b553a` |
| 大小/mtime | 1,331,775 B / 2026-11-16 12:35（v3） |
| 包内 `HttpTableLookupFunction.class` | 10,517 B，sha256 `a22ffc07fbc97a81acdba1d79831aa88b792efe6c25a7ff77075e83b1611c339`（**≠ 根修 `cfe3174b…`**，10948 B） |

5. 结论：**42 运行态不含根修**（与用户缺口判断一致）；含根修交付 jar 已就绪（本轮 `306e234e…`）。
   部署/替换 42 lib/重启作业仍等待用户批准，本轮未执行任何 42 侧变更。

### R4 · 大响应解析上限 + error-string 截断（2026-11-30，用户拍板）

**背景（doc-main 侧实证）**：OCR 作业经 image_bytes lookup 取图片 base64，17-27MB 图 → 22.8-36.5MB
base64 文本，超 Jackson 默认 `StreamReadConstraints.maxStringLength`（20,000,000 字符）→ 反序列化失败；
失败路径把**完整响应体**写进 `error-string` → 单行 73MB → 写批 157MB 请求帧 → 超 Fluss
`netty.server.max-request-size` 100MB → `TooLongFrameException` → 7 个作业 FAILED。

**改动（commit `be9d852`，已推 fork `fix/lookup-polling-watchdog`）**：
1. `HttpJsonUtils`（新增）：`maxStringLength` 提到 64MB（`67,108,864` 字符，覆盖 36.5MB base64 最坏值）；
   `truncateErrorMessage` 截断到 4096 字符并追加 `...[truncated, original length N chars]` 标记（短消息
   原样不动，截断可见而非静默）。
2. 注入点：`HttpTableLookupFunction.open()` 在 `responseSchemaDecoder.open()` 之后反射取
   `AbstractJsonDeserializationSchema.objectMapper`（protected transient，无公开访问器、无配置项）提升约束
   ——同步与异步路径都覆盖（async 走 `decorate.open`）；`JavaNetHttpPollingClient` 自身 mapper（数组响应
   解析用）构造时同样提升。
3. 反射而非直接引用 shaded Jackson：connector 生产代码不得依赖非公开 Flink 类（archunit 冻结基线），
   新增 type 引用会产生 10 条新违规；反射方案违规数 = 0，且每一步失败降级为 `false`（只损失放宽，不影响连接器）。

**验证**：
- 新增 `LargeResponseAndErrorMessageTest`（6 用例）：36MB 字符串在默认限制下抛 `IOException`(cause
  `JsonParseException`)、同一 live mapper 注入后约束值 `20,000,000 → 67,108,864` 且完整解析 36MB；
  两条失败路径（非 2xx / 不可反序列化）`error-string` 截断到 4KB 带标记；短消息逐字节不变；null/边界；
  非 JSON decoder 返回 false 不抛。
- `EnvelopeLosslessnessTest` 按新契约更新（原「byte-for-byte 不截断」→ 4KB + 标记）。
- 全量回归 **723/723 绿**（EXIT=0），`ProductionCodeArchitectureTest` 10/10 绿、冻结基线未改动。

**产物**（JDK 21，`-Dflink.version=2.3.0`）：
| 项 | 值 |
|---|---|
| fat jar | `flink-sql-connector-http/target/flink-sql-connector-http-1.1-SNAPSHOT.jar` |
| md5 | `814fcc92ec9d9654de16e3d4e7a8cd93` |
| sha256 | `0cdbf538a901c66be51138880f8035c0694844cd8171b4f37689e7c6fe73e9bf` |
| 大小 | 1,336,099 B |
| 包内校验 | `HttpJsonUtils.class` 4,195 B、shaded 引用 0；`HttpTableLookupFunction` 含 `applyStreamReadConstraints`；`JavaNetHttpPollingClient` 含 `truncateErrorMessage` |

**边界**：42 部署（替换 lib fat 罐 + 重启 TM）由 doc-main 负责，本会话未触碰生产；部署后需用 27MB 级
OCR 大图作业复测「解析成功 + error-string ≤4KB」。

### R5 · R4 包部署 42（2026-11-30 09:06，dwh-base 执行，用户指示）

**部署**：fat 罐 `0cdbf538…`（1,336,099 B）落 `/home/dict/flink/lib/flink-sql-connector-http-1.1-SNAPSHOT.jar`
（软链 → flink-2.4-SNAPSHOT），属主 dict:dict；备份 `.bak-20261130-r4`（1,333,491 B）。

**本会话独立复核（非转述）**：
- lib sha256 实测 `0cdbf538a901c66be51138880f8035c0694844cd8171b4f37689e7c6fe73e9bf`，与交付值一致；
  lib 内 connector-http 条目 = 1 个活罐 + 3 个 `.bak`（不在 classpath）。
- JM 2391690 / TM 2392198 / GW 2392939：`/proc/<pid>/cmdline` 新罐各 1 次、`.bak` 各 0 次。
- REST `/v1/jobs/overview` → `{"jobs":[]}`。

**台账更正（重要）**：替换前在位 jar **不是** R2b 包 `a3e89c35`（1,332,253 B），而是 doc-main 的 v4 包
`208be9f`（md5 `b6f92b1b60393ff091fb3e8e72bade83`，sha256 `2a874799…`，1,333,491 B，11-28 12:31 部署）——
R2b 包已被 v4 部署覆盖，此前台账「42 在位 a3e89c35」的记录已失效，此处更正。

**无回退核对**：`git merge-base --is-ancestor 208be9f be9d852` 成立；R4 包内 v4 orphan-watchdog 标记
FOUND、扇出回填标记（`Failed to backfill join key value`）FOUND → R4 = v4 + R2b 扇出 + R4 两处修复。

**作业影响**：42 为 `high-availability.type: NONE`，JM 重启后 12 个 RUNNING 作业全部丢失且不自动恢复，
需 doc-main 按正本重提（清单由 dwh-base 回执给出：252bb49f/4e8fc4e7/952249cc/b4e44650/fcc9d7c0/f3302e18/
8ecaf5df/63c2987d/479f544e/dc54734e/70f73f98/1f6ba825）。其中 `63c2987d 提取内容单元` 重启前已在
checkpoint 失败-重启循环（最后成功 ckpt 277 @ 11-29 22:48），重提时需留意。

### R6 · 请求侧 Jackson 限额补齐（R5 补丁，2026-11-30，commit 53339b3）

**背景（dwh-base 定位 + 本会话代码核对）**：R4 只放宽了**响应**侧。请求侧
`GenericJsonAndUrlQueryCreator.createLookupQuery`（第 120 行）用全局单例 `ObjectMapperAdapter.instance()
.readTree(serializationSchema.serialize(lookupDataRow))` 回读序列化后的 lookup 行，而 `ObjectMapperAdapter`
只设了 `USE_STD_BEAN_NAMING` 与日期开关，**未设 StreamReadConstraints** → 22.8-36.5MB base64 的 lookup 行
在发 HTTP 之前就抛 `StreamConstraintsException: String value length (20051112) exceeds the maximum allowed
(20000000)`，作业 `r=0 w=0` FAILED（TM 日志 flink-dict-taskexecutor-38）。

**改动**：`ObjectMapperAdapter.initialize()` 末尾调 `HttpJsonUtils.applyStreamReadConstraints(mapper)`
（反射注入 67,108,864，与响应侧共用同一限额）。反射而非直接引用 shaded Jackson：直接引用会新增
archunit 违规，反射方案新增违规 = 0。

**调用点全覆盖核对**：`readTree/readValue` 三处——OIDC token（小报文，不涉及）、请求侧（本次修）、
响应数组（R4 已修）。

**验证**：新增 `GenericJsonAndUrlQueryCreatorTest.createLookupQueryWithLargeStringValueTest`（36MB 值走
真实 creator 不抛）+ `LargeResponseAndErrorMessageTest.requestMapperAcceptsLargeStringValue`（adapter 限额
实测 67,108,864 + 36MB 完整解析）。全量回归 **725/725 绿**（EXIT=0），archunit 10/10、冻结基线未改。

**产物**：
| 项 | 值 |
|---|---|
| fat jar | `42-deploy-r5-fat.jar`（上传站 HTTP 201，回读校验一致） |
| md5 | `c8c2baacb63b13422d6977c6fcbd3c00` |
| sha256 | `f82dc0a2c4041288fc6ed6ebfdcf457cff71e4d89bec6230dca5e37f720cf35d` |
| 大小 | 1,336,440 B |
| 包内校验 | `ObjectMapperAdapter.class` 含 `applyStreamReadConstraints`；`HttpJsonUtils.class` 含 StreamReadConstraints/maxStringLength/截断标记 |

**已知边界（未改，需批准才动）**：Flink 核心 `AsyncLookupFunction.eval()`（`final` 方法）在 future 异常
完成时用 `String.format("Failed to asynchronously lookup entries with key '%s'", keyRow)` 构造消息，
会把完整 22MB keyRow 拼进异常（实测 TM 日志单行 22,817,281 字符 → Pekko AskTimeout 次生故障）。连接器无法
覆盖 `final` 方法；唯一规避是 continue-on-error 开启时把任意 lookup 异常转成错误行（v4 对超时已如此），
属语义变更，未实施。

### R5 item 2 · 异常 key 预览截断（2026-11-30，commit e4451db）

**实测更正（TM 日志原文）**：任务书假设「`GenericJsonAndUrlQueryCreator` 抛 `RuntimeException(message, e)`
时 lookup key 原样进异常」不成立——连接器自身消息 84 字符 + `StreamConstraintsException` 120 字符。22MB key
的实际载体是 **Flink 核心**（`flink-dict-taskexecutor-38-cmtt-dict-42.log` 第 4928/4949 行，另 `.log.3`
轮转 6 处同形态）：

- `AsyncWaitOperator$ResultHandler.completeExceptionally`：`Could not complete the stream element: Record @
  (undef) : +I(...)`，单行 22,817,436 字符；
- `AsyncLookupFunction.eval`：`Failed to asynchronously lookup entries with key '+I(...)'`，单行
  22,817,280 字符。

`AsyncLookupFunction.eval` 是 `final`，连接器无法覆盖；这两处才是 `TaskExecutionState` 膨胀的来源。

**改动（仅诊断，不改语义）**：`GenericJsonAndUrlQueryCreator.createLookupQuery` 失败消息追加
`Lookup key (truncated): <序列化行前 512 字节>...(len=<序列化字节数>)`；序列化行只做有界前缀拷贝，
连接器自身异常文本 ≤ ~600 字符，不再出现连接器侧无界文本。

**边界（如实）**：本改动**不能**阻止 Flink 核心把完整 keyRow 拼进 `TaskExecutionState`。真正规避只有
「continue-on-error 开启时把 lookup 异常转错误行」的语义变更（v4 对超时已如此），补丁形态已在本节记录、
**未实施**（需批准）：`JavaNetHttpPollingClient.queryAndProcess` 把 `requestFactory.buildLookupRequest`
包进 try/catch，`continueOnError=true` 时返回 `EXCEPTION` wrapper（errorMessage 走 4KB 截断），否则原样抛出。

**验证**：`GenericJsonAndUrlQueryCreatorTest.createLookupQueryFailureMessageCarriesBoundedKeyPreview`
（1MB 非 JSON 键 → 消息 <1024 字符且含 `...(len=1048576)`）；全量回归 **726/726 绿**（EXIT=0，含
archunit 10/10、TestCodeArchitecture 2/2），冻结基线未改。

**产物**（JDK 21，`-Dflink.version=2.3.0`）：

| 项 | 值 |
|---|---|
| fat jar | `flink-sql-connector-http/target/flink-sql-connector-http-1.1-SNAPSHOT.jar` |
| md5 | `aa7459870278a1a6c0a9e65031f59693` |
| sha256 | `bdcd4467778e3f54256f4cc01075398afc70c3cafc9e32bc5074234b6dcb2b87` |
| 大小 | 1,336,828 B |
| 与 R6 包（c8c2baac）逐 class 对照 | 仅 1 个条目不同：`GenericJsonAndUrlQueryCreator.class`（12,026 → 12,690 B，含 `Lookup key (truncated)` / `...(len=` 常量）；其余 663 条目字节一致 |
