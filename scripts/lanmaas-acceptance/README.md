# Lanmaas 测试环境滚动升级验收

按下列顺序验收。每段保存版本、节点、北京时间、命令退出码和对应证据。验收负责人只在测试环境执行。默认使用合成数据。若另有明确授权需要对照生产历史，由数据负责人提供脱敏后的必要聚合字段，例如小时、汇总后的账号维度、渠道、模型、请求数、Token 和额度合计。验收过程不连接生产，不接收原始会话、密钥或可识别用户数据。

## 1. 准备版本、环境和凭据

1. 从发布清单取得当前旧版和目标候选的镜像摘要。记录测试入口、两版直连入口、主节点与备节点角色、稳定且唯一的 `NODE_NAME`、测试主库与日志库，以及正常的请求和数据库监控基线。确认全部地址和凭据由测试环境负责人提供。对测试数据库留恢复点，记录恢复方法及旧镜像。把两个网关直连入口转发到**不同的本机端口**，例如 13001、13002。用实例清单和部署记录核对每个端口实际对应的版本及节点。
2. 开一个 Bash 终端，安装 Python 3.9+、curl、浏览器。历史合成数据使用 MySQL 客户端，需要**独立的测试主库和日志库**，且只能有本轮合成数据。只有使用同一数据库同时承载主数据和日志时，两个客户端配置才指向同一测试库。ClickHouse 日志库不支持这一历史回算验收。
3. 建一个低配额、钱包付费的 `qa-` 流量账号，发行限模型的专用 API 令牌。另建一个干净的 `qa-` 账号用于历史 SQL。日常用管理员控制台访问令牌，跑历史脚本时用有 Root 权限的**测试控制台访问令牌**。令牌通过环境变量输入，浏览器从测试登录页正常登录。若要验证普通账号自己的日志，再导出普通流量账号的控制台访问令牌。三个凭据各司其职。
4. 混跑前停止历史回算节点并暂停提交历史任务。滚动阶段暂停人工业务导入和导出。待候选主节点完成迁移、旧节点全部退出且最后一批看板汇总写入主库后，再启动回算节点并恢复提交历史任务和人工导入导出。若回算节点进程提前启动，会等待主库和日志库的回算表及字段就绪。

新旧网关沿用常规滚动发布，继续使用同一主库和日志库，以及现有的 `BATCH_UPDATE_ENABLED` 配置。看板在各节点内存按小时累计，定期向主库写入汇总，正常停机也会提交剩余批次。候选节点重试同一汇总批次时，主库按批次标识去重。若节点异常退出造成汇总缺口，先核对原始消费日志是否完整，再在低峰由独立节点重算对应小时。

```bash
cd scripts/lanmaas-acceptance   # 从候选代码根目录执行
umask 077
set -o pipefail
export OLD_GATEWAY=http://127.0.0.1:13001
export NEW_GATEWAY=http://127.0.0.1:13002
export MODEL=deepseek-v4-validation
export RUN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/lanmaas-stage.XXXXXX")"
read -rs -p '测试控制台访问令牌 ' LANMAAS_ADMIN_ACCESS_TOKEN; echo
read -rs -p '测试专用 API 令牌 ' LANMAAS_RELAY_TOKEN; echo
export LANMAAS_ADMIN_ACCESS_TOKEN LANMAAS_RELAY_TOKEN
```

如需普通账号视角，同法读取并导出 `LANMAAS_OWNER_ACCESS_TOKEN`。脚本默认只连回环，确需走远程入口时填写经确认的 **HTTPS 测试网关**并增加 `--allow-remote-staging`。下文混跑片段固定使用回环。脚本输出仅保留必要的结果和测试请求 ID。证据按测试访问权限保管。

## 2. 配置合成百炼渠道，建立扣费对照

1. 在测试内网或测试集群的独立工作负载运行以下命令。监听地址按部署位置选，`0.0.0.0` 只用于已有网络隔离的工作负载。用私有 Service 或测试专用地址提供访问，入站只放行测试网关，禁止暴露公网，mock 无须访问外网。用网关的网络身份验证健康页。容器内的 `127.0.0.1` 仅适用于同一网络命名空间。

```bash
python3 mock_upstream.py --host 0.0.0.0 --port 19081 --cancel-wait 4
# 在测试网关所在网络内，将地址换为测试 Service 实际地址
export MOCK_BASE_URL=http://lanmaas-acceptance-mock:19081
curl --fail --silent --show-error "$MOCK_BASE_URL/healthz"
```

2. 在两版可见的测试配置中建立唯一启用的阿里百炼类型渠道（类型 17）。Base URL 填 mock 的根地址，不带路径，渠道密钥填合成占位值。仅测试账号所在的受控分组可选中该渠道。模型用 `deepseek-v4-validation`，如需并行分组可加独有后缀，由脚本的 `--model` 同步传入。为测试控制台的 Playground 同样单独配置这个模型。真实百炼渠道保持原配置，不向其中登记测试别名，不给合成渠道绑定真实密钥或生产模型。关闭这个测试模型的重试或隔离其重试路径，避免 429 导致渠道被自动停用、请求转走或掩盖第一次错误。
3. 核对实际适配路径。网关 `/v1/chat/completions` 转到百炼 `/compatible-mode/v1/chat/completions`。网关 `/v1/messages` 转到原生百炼 `/apps/anthropic/v1/messages`。渠道设置了模型映射时核对**上游模型名**；它要命中 `ALI_ANTHROPIC_MESSAGES_MODELS`，默认含 `deepseek-v4`。入口和 mock 的协议应与上述一致，检查测试渠道无重复、mock 健康、SSE 未被代理缓冲。
4. 建立固定夹具计价。隔离的测试库可设模型倍率 1、输出倍率 1、缓存倍率 0.02、分组倍率 1，确认此别名没有固定价、表达式价格或额外倍率覆盖。Chat 的 100 输入含 90 缓存，Claude 的 10 非缓存输入与 90 缓存相加后是 100；两种协议均有 30 输出。按该配置正常单请求扣 42 原始额度单位。若环境已有专用定价，先按受控计价配置独立算出单笔期望，再作为 `--expected-quota` 传入。启用测试看板采集，并记录其刷新周期。
5. 两版使用与目标环境相同的 `BATCH_UPDATE_ENABLED` 设置。每次跑前后从**测试主库**读取用户余额、已用额度、请求计数、令牌余额与已用额度、渠道用量，并用日志库消费日志核对。开启批量更新时，在请求结束后检查账务字段，等批次落库后取最终快照。测试账号和令牌在快照之间没有其他流量，用有限额令牌。可按下列模板由 DBA 配置对应的本机测试 MySQL login path，确认服务器和数据库名后执行。将 ID 换为测试配置显示的数字。

```bash
export MAIN_DB=qa_lanmaas_main
export LOG_DB=qa_lanmaas_logs
QA_USER_ID=123; QA_TOKEN_ID=456; QA_CHANNEL_ID=789
snapshot() {
  mysql --login-path=lanmaas-qa-main --database="$MAIN_DB" --batch --raw <<SQL
SELECT id, quota, used_quota, request_count FROM users WHERE id = $QA_USER_ID;
SELECT id, user_id, remain_quota, used_quota FROM tokens WHERE id = $QA_TOKEN_ID;
SELECT id, used_quota FROM channels WHERE id = $QA_CHANNEL_ID;
SQL
}
snapshot > "$RUN_DIR/control-before.tsv"
python3 verify.py --base-url "$NEW_GATEWAY" --mock-base-url "$MOCK_BASE_URL" \
  --model "$MODEL" --expected-quota 42 \
  --case chat-ok --case chat-stream --case claude-ok --case claude-stream \
  | tee "$RUN_DIR/control.jsonl"
snapshot > "$RUN_DIR/control-after.tsv"
```

四笔正常请求的用户和令牌余额各减 168，用户、令牌、渠道已用各增 168，用户请求数增 4。消费日志恰有四条，每条 42，按数据库的原始额度核对。用不同期望额度时，按四笔之和对照。用下一节的直连 API 请求取得旧版同等流量和账务变化作为基线。同步模式核对即时变化，批量模式等账务写入后核对最终差额。

## 3. 混跑两版与共享账务

先确认其余节点能承接流量。把旧主节点摘流，等待在途请求结束并正常关停，确认最后一批看板汇总已写入主库。用候选镜像启动主节点，由该节点迁移主库和日志库。候选从节点在两库迁移完成后再接流量。保留一个旧网关用于混跑核对，两版独立直连、共用指定测试库和 Redis，使用同一个专用渠道。阶段开始和结束时从实例清单及网关日志确认版本和流量落点。以下用同一个限额账号在两版并行发正常 API 请求，覆盖缓存用量相等的两种协议。每版各 8 笔，共 16 笔，前后均保存主库快照。

```bash
snapshot > "$RUN_DIR/mixed-before.tsv"
python3 -B - <<'PY' | tee "$RUN_DIR/mixed.jsonl"
from concurrent.futures import ThreadPoolExecutor
import os
import secrets
from verify import CASES, Gateway, is_loopback, parse_origin, report, require

model = os.environ["MODEL"]
run_id = secrets.token_hex(6)
cases = CASES[:4]
origins = {label: parse_origin(os.environ[env])
           for label, env in (("old", "OLD_GATEWAY"), ("new", "NEW_GATEWAY"))}
require(all(is_loopback(origin.hostname) for origin in origins.values()), "use two loopback staging forwards")
require(origins["old"] != origins["new"], "old and new must have separate origins")

def invoke(label, repeat, case):
    gateway = Gateway(origins[label], 20, os.environ["LANMAAS_RELAY_TOKEN"], None)
    marker = f"lanmaas-validation:{case.name}:{run_id}-{label}-{repeat}"
    request_id = gateway.invoke(case, model, marker)
    report(case.name, "pass", version=label, request_id=request_id,
           upstream_request_id=f"mock-upstream-{case.name}-{run_id}-{label}-{repeat}")
    return request_id

with ThreadPoolExecutor(max_workers=4) as pool:
    jobs = [pool.submit(invoke, label, repeat, case)
            for repeat in range(2) for case in cases for label in origins]
    ids = [job.result() for job in jobs]
require(len(set(ids)) == len(ids) == 16, "expected 16 distinct gateway request IDs")
report("mixed", "pass", requests=len(ids), per_version=8)
PY
snapshot > "$RUN_DIR/mixed-after.tsv"
```

- 以记录的 Lanmaas ID 在日志库逐笔核对，同一 ID 应只有一条消费；账单应当等于成功行的额度总和。按 42 的夹具价，16 笔共 672，用户请求数增加 16。核对令牌、用户、渠道、模型和总计，并确认请求确实进入标记的两个版本。旧版本日志若缺新字段、旧日志节点若不可证实，只使用可核验的账号、渠道、模型和合计；节点命中由直连和网关证据证明。混跑期间使用只读查询，例如以下命令会生成对应 16 笔的安全查询，写文件只用于留证。

```bash
python3 - "$RUN_DIR/mixed.jsonl" <<'PY' > "$RUN_DIR/mixed-check.sql"
import json
import re
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    rows = [json.loads(line) for line in source]
ids = [row["request_id"] for row in rows if row.get("request_id")]
if len(set(ids)) != len(ids) or len(ids) != 16 or any(not re.fullmatch(r"[A-Za-z0-9._:-]{1,64}", x) for x in ids):
    raise SystemExit("expected 16 distinct staging request IDs")
sql_ids = ", ".join("'" + value + "'" for value in ids)
print("SELECT request_id, user_id, token_id, channel, model_name, COUNT(*) AS rows_seen, SUM(quota) AS charged"
      " FROM logs WHERE type = 2 AND request_id IN (" + sql_ids + ")"
      " GROUP BY request_id, user_id, token_id, channel, model_name ORDER BY request_id;")
PY
mysql --login-path=lanmaas-qa-logs --database="$LOG_DB" --batch --raw \
  < "$RUN_DIR/mixed-check.sql" > "$RUN_DIR/mixed-logs.tsv"
```

- 沿用目标环境的批量配置完成两轮相同流量的对照。开启批量更新时，核对在途请求和计费批次都已处理后再关停节点。待退出实例写入最后一批看板汇总后，读取最终快照。混跑时按本节的正常请求用例验证，完整的 `verify.py` 导出验证放到滚动结束后。
- 第 2 项已接受风险按本次约定处理：异常停机时在途退款窗口的已知风险保留，本次不修改停机退款。计划内升级按摘流、等待在途请求结束、正常关停、确认剩余看板汇总入库的顺序验收。若压力或异常与已接受范围不符，停止并记录。
- 待候选主节点迁移完成、混跑结果一致，再逐个摘流、排空在途请求、正常关停并确认看板汇总入库，然后升级其余旧节点。切回流量前验证该节点健康、流式请求和账务。轮转完成后核对所有服务节点均为目标版本、旧节点请求已结束且写入已稳定，再开放人工导入导出和回算。

## 4. 目标版本的真实网关 API、浏览器与审计

使用测试 Root 访问令牌执行详情验收。验收输出只记录检查结果和请求 ID。

```bash
read -rs -p '测试 Root 控制台访问令牌 ' LANMAAS_ROOT_ACCESS_TOKEN; echo
LANMAAS_ADMIN_ACCESS_TOKEN="$LANMAAS_ROOT_ACCESS_TOKEN" \
python3 verify.py --base-url "$NEW_GATEWAY" --mock-base-url "$MOCK_BASE_URL" \
  --model "$MODEL" --expected-quota 42 --verify-payload | tee "$RUN_DIR/relay.jsonl"
```

- 通过条件为汇总 `failed=0`。正常 Chat / Claude 单次与 SSE 都有既定内容、用量、请求 ID 及消费；429、504、异常 Claude SSE、畸形用量和超长错误码分别走预期状态和错误记录，额度为零。超长码以受控的 `bad_response` 记录。若测试站点关闭通用错误日志，仍要求候选应保留脚本覆盖的诊断记录。
- `client-cancel` 在首帧后关闭。按该笔 ID 检查同一条消费记录的 `other.stream_status.end_reason=client_gone`、日志 `other.admin_info.usage_billing_path`，以及实扣与返回前可估算的输入、已发输出。无上游末尾用量的 Chat 流应走本地估算，按记录可见 `local` 或明确的 `billing-usage-openai-estimated` 路径，且无畸形字段时不应归为厂商用量异常。完整流若厂商已经提供有效用量、网关却未在结算选用，检查管理员诊断 `local_usage_diagnostic=usage_not_selected`，归因于网关，不能把它算作厂商漏报。断流扣额以该笔用量为准；普通账号视角不应看到管理员诊断。
- Chrome 登录测试控制台，打开 `/playground`。选测试模型，输入 `lanmaas-validation:chat-stream:browser-01` 并流式发送，页面应显示 `lanmaas-validation-ok`。浏览器网络面板确认真实 `/pg/chat/completions` 请求成功并保存响应头里的 Lanmaas ID。若页面是非流式，使用 `chat-ok` 标记。用本轮唯一标记替换 `browser-01`。
- 打开 `/usage-logs/common`。分别用 `relay.jsonl` 里的 Lanmaas ID 和厂商请求 ID 查同一条日志，故意错配两列时应无结果。普通明细 CSV 核对请求 ID、状态与额度。异常 CSV 选择 7 天、30 天或本月，确认 429、504、解析失败、用量字段异常、异常断流都能导出。检查 `invalid-usage` 的 `invalid_usage_fields`、`prompt_tokens` 和备选 ID，确认异常 CSV 只包含异常在各次尝试中的摘要和关联字段。
- 用 Root 打开日志工具栏的「异常报文」，粘贴各笔 Lanmaas ID。按尝试核对入站请求、发往上游的请求、上游响应和网关回包。核对畸形 Claude SSE 有单独的异常事件。凭据应遮蔽，超长、二进制、断流未收到的正文应有对应标记。常规管理员可看异常摘要，普通账号仅能看其授权的普通明细。
- 打开 `/usage-logs/audit`，核对登录、报文查看和历史回算操作的账号和节点。报文查看事件 `view_relay_anomaly` 记录操作者、异常记录 ID 和模型请求 ID。审计自身的请求 ID 可在操作响应头找到，用 `verify.py --audit-request-id "$AUDIT_ID"` 验证。确认审计和 CSV 无凭据或对话正文。

如需加验真实百炼连通性，由测试渠道负责人提供已授权、低配额的测试厂商渠道与支持两个协议的实际模型。用独立测试别名分别在网关 API 请求一次正常 Chat 和原生 Claude，发送短合成文本，收集状态、原始用量、两类 ID 与结算。保持其与 mock 专用模型、测试账号及统计窗口可区分，真实渠道请求只有在明确获准时执行。

## 5. 独立节点和历史数据回算

主节点先完成主库、日志库迁移。待旧节点退出、在途执行结束并确认看板写入已稳定后，按原始消费日志的覆盖范围配置历史任务。合成夹具使用专用测试主库和日志库。可先用目标网关迁移再停止全部后台服务，确认所选两个北京时间自然日没有消费或对账历史，且归档表和进度表为空。库中已有归档进度时，为此测试另建隔离库。测试环境的存量数据用只读快照和下面的压力验收。

### 启动方式

- 现有网关保留原来的主从角色，继续处理每日对账归档、历史任务提交和状态查询。看板历史回算与对账 Token 补算由回算节点执行。独立节点使用同一个候选镜像，配置 `NODE_TYPE=history-worker`、唯一的 `NODE_NAME`（例如 `qa-history-worker`）和指向同一测试集群的 `SQL_DSN`、`LOG_SQL_DSN`。独立节点单副本启动，使用独立的部署标签，确保网关 Service 的选择器仅匹配网关 Pod。启动日志出现 `history worker waiting for database readiness` 表示仍在等待数据库，每 5 秒检查一次。出现 `history worker started` 后才领取任务，按顺序执行看板小时历史任务及对账 Token 补算。用任务结果的 `locked_by` 核对任务归属。网关负责迁移和清理过期的任务执行权。
- 回算节点的 HTTP 监听仅提供 GET 和 HEAD `/api/status`，沿用现有 `PORT`（默认 3000）。监听启动后即返回 HTTP 200，等待数据库时也保持 200。已有的 `/api/status` 存活、就绪探针配置可直接复用。检查实际数据库就绪状态时，用 GET 确认响应中 `data.node_type` 为 `history-worker`。`data.ready=false` 表示仍在等待主库或日志库，`data.ready=true` 表示双库已就绪、可以领取任务。
- 回算节点沿用网关现有的日切时区。使用北京时间的环境配置 `TZ=Asia/Shanghai`。对账页可直接提交统一回算。单独验收看板小时回算 API 时，将处理提交的网关配置为 `DASHBOARD_TOKEN_BACKFILL_START=2099-01-01`。需要自动补算历史看板时，在回算节点上设置实际起始日期。独立回算节点启动后仍会在允许窗口内补齐最近已归档日期的对账 Token。`DASHBOARD_TOKEN_BACKFILL_WINDOW` 默认为北京时间 `00:00-07:00`，`DASHBOARD_TOKEN_BACKFILL_MAX_LOGS_PER_SECOND` 默认是 40。测试时按隔离环境设置，发布时按线上低峰的日志速率和数据库余量定值。
- 独立节点把扫描和聚合移出网关进程。网关和回算节点仍共享数据库侧的连接、I/O 和 CPU 预算。本版本回算进程每个数据库连接池最多 4 个连接、保留最多 2 个空闲连接。独立主库和日志库分别计算，单库模式共用一个连接池。负载保护采样日志主键的增长速率和回算进程连接池，发布验收还要检查数据库全局负载、请求错误和延迟。

### 合成两小时和两日归档

手工 API 的作用域是所选时间内的全部账号，按账号和模型筛选仅用于核对结果。以下用两天交界处相邻两小时做夹具。默认选 14 天前的北京时间 23:00。完整旧日有 2 条原始消费，数据归档中的第二天故意缺一条原始消费。

```bash
read -rs -p '测试 Root 控制台访问令牌 ' LANMAAS_ADMIN_ACCESS_TOKEN; echo
export LANMAAS_ADMIN_ACCESS_TOKEN
HISTORY_USER_ID=234   # 替换为独立测试库账号 ID
HISTORY_USER=qa-hist
HISTORY="$RUN_DIR/history"
python3 history_fixture.py --user-id "$HISTORY_USER_ID" --username "$HISTORY_USER" \
  --run-id "$(date +%s)" --model "$MODEL" --out "$HISTORY"

read -r START END DAY_START DAY_END < <(python3 - "$HISTORY/expected.json" <<'PYTHON'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    spec = json.load(source)
start = spec["complete_hour"]["manual_request"]["start_timestamp"]
end = spec["incomplete_hour"]["manual_request"]["end_timestamp"]
print(start, end, start - 23 * 3600, end + 23 * 3600)
PYTHON
)
mysql --login-path=lanmaas-qa-main --database="$MAIN_DB" --batch <<SQL
SELECT @@hostname, DATABASE(), VERSION();
SELECT id, username FROM users WHERE id=$HISTORY_USER_ID;
SELECT COUNT(*) AS original FROM quota_data WHERE created_at >= $START AND created_at < $END;
SELECT COUNT(*) AS rebuilt FROM dashboard_rebuilt_quota_data WHERE created_at >= $START AND created_at < $END;
SELECT COUNT(*) AS markers FROM dashboard_rebuilt_quota_hours WHERE created_at >= $START AND created_at < $END;
SQL
mysql --login-path=lanmaas-qa-logs --database="$LOG_DB" --batch <<SQL
SELECT @@hostname, DATABASE(), VERSION();
SELECT COUNT(*) AS consumption FROM logs WHERE type=2 AND created_at >= $DAY_START AND created_at < $DAY_END;
SELECT COUNT(*) AS archive FROM reconciliation_daily_summaries;
SELECT COUNT(*) AS archive_state FROM reconciliation_archive_states;
SQL
```

计数必须全部为 0，账号和两个库的身份正确。以下 SQL 第一次导入主库返回 `2`，日志库依次返回 `3`、`2`、`1`，再次执行全部返回 `0`。记录导入结果后启动网关，先把独立回算节点保持在停止状态。

```bash
for round in first repeat; do
  mysql --login-path=lanmaas-qa-main --database="$MAIN_DB" --batch < "$HISTORY/seed-main.sql" \
    | tee "$RUN_DIR/seed-main-$round.tsv"
  mysql --login-path=lanmaas-qa-logs --database="$LOG_DB" --batch < "$HISTORY/seed-logs.sql" \
    | tee "$RUN_DIR/seed-logs-$round.tsv"
done

history_snapshot() {
  for check in main ledger logs archive; do
    side=main; db="$MAIN_DB"
    if [ "$check" = logs ] || [ "$check" = archive ]; then side=logs; db="$LOG_DB"; fi
    mysql --login-path="lanmaas-qa-$side" --database="$db" --batch --raw \
      < "$HISTORY/check-$check.sql" > "$RUN_DIR/history-$check-$1.tsv" || return
  done
}
history_snapshot before
```

### 正常流量和高峰保护

先在 worker 关闭时用流量账号执行对照，记录计划与实际吞吐量、P50/P95/P99、错误数和未发出请求数。验收环境按生产峰值和真实的协议及流式比例准备容量；以下 20 请求/秒仅为验证保护开关的合成演练，不能作为生产性能证明。压测用的账号与历史夹具账号分开。对照和各测试阶段留证数据库 CPU、读写 IOPS、连接等待、慢 SQL 和网关超时。完整的历史扫描耗时用足够代表上线月份的日志量分小时实测，逐步扩大窗口。

```bash
history_check() {
  python3 verify_history.py --base-url "$NEW_GATEWAY" --expected "$HISTORY/expected.json" \
    --worker-name qa-history-worker "$@"
}
relay_load() {
  python3 relay_load.py --base-url "$NEW_GATEWAY" --mock-base-url "$MOCK_BASE_URL" \
    --model "$MODEL" "$@"
}
wait_load_start() {
  for trial in {1..50}; do
    grep -q '"case": "load_started"' "$1" && return
    kill -0 "$2" 2>/dev/null || return 1
    sleep 0.2
  done
  return 1
}
snapshot > "$RUN_DIR/load-ledger-before.tsv"
relay_load --label control --rps 20 --seconds 30 > "$RUN_DIR/load-control.jsonl"
# 测试 worker 需设置 DASHBOARD_TOKEN_BACKFILL_MAX_LOGS_PER_SECOND=5，并处在允许窗口。
# 启动独立 worker 后用同样的流量。看到 load_started 后运行双任务验证。
relay_load --label pressure --rps 20 --seconds 45 > "$RUN_DIR/load-pressure.jsonl" &
pressure_pid=$!
wait_load_start "$RUN_DIR/load-pressure.jsonl" "$pressure_pid" &&
  history_check --expect-load-pause | tee "$RUN_DIR/history-pause.jsonl"
wait "$pressure_pid"

# 低于限值时仍有正常用户请求。历史任务从上次返回的下一小时或日期重新提交。
relay_load --label recovery --rps 2 --seconds 45 > "$RUN_DIR/load-recovery.jsonl" &
recovery_pid=$!
wait_load_start "$RUN_DIR/load-recovery.jsonl" "$recovery_pid" &&
  history_check | tee "$RUN_DIR/history.jsonl"
wait "$recovery_pid"
snapshot > "$RUN_DIR/load-ledger-after.tsv"
history_snapshot after
cmp "$RUN_DIR/history-ledger-before.tsv" "$RUN_DIR/history-ledger-after.tsv" &&
  cmp "$RUN_DIR/history-logs-before.tsv" "$RUN_DIR/history-logs-after.tsv" &&
  cmp "$RUN_DIR/history-archive-before.tsv" "$RUN_DIR/history-archive-after.tsv"
diff -u "$RUN_DIR/history-main-before.tsv" "$RUN_DIR/history-main-after.tsv"
```

- 高峰时两个任务都应记录 `log_rate_high`，未开始回算的小时和日期保持原样。手工任务把下一段游标写入任务结果并结束，压力回落后从该游标提交剩余时间。若任务显示 `outside_quiet_window`，在允许窗口重新提交。
- 低负载执行完整小时后，查询从 1 笔 / 40 Token / 42 额度更新为 2 笔 / 260 Token / 84 额度。缺行小时拒绝覆盖，保留 2 笔 / 260 Token / 84 额度。完整日的对账单补齐到 260 Token；缺行日保留空值。对账单原始费用和请求数不变。同月包含缺行日时，月结总 Token 显示未知，不能把已补齐的小计当成月总量。跨月按各自账期核对。
- 在页面检查看板数值和现有对账单的「请求数」「总 Token」列。脚本通过 `GET /api/data/`、`GET /api/reconciliation/bills` 及现有对账 XLSX 核对同一结果。原始消费日志、旧对账归档的笔数和费用、历史账号钱包及令牌余额应与快照完全一致。看板只新增对应小时的重建行，原桶保留。
- 同时核对实时压测账号。三段 `load_finished` 均要求没有错误、丢发和重复请求 ID。按 `load_request` 输出的 ID 对照消费日志，始终是一笔请求一笔扣费。固定夹具每笔 42 原始额度。用户、令牌和渠道的额度变化应该等于本轮成功笔数乘以 42。重复多轮相同流量，再对比全周期吞吐量、P95/P99 和数据库指标与预先约定的阈值。

### 回算期间的吞吐量

用另一套隔离双库比较空闲和正在扫日志时的流量。选取六个尚未回算、无既有数据的连续旧小时，每小时构造 10 万条合成消费。以下为 MySQL 8 的单小时 SQL，替换起始时间、专用测试用户 ID 和名称，每个小时只执行一次并保存插入行数。不同小时的测试请求 ID 以小时时间戳区分。

```sql
SET @hour_start = 1794009600;
SET @fixture_user_id = 234;
SET @fixture_username = 'qa-hist';
INSERT INTO logs
  (type, user_id, username, model_name, created_at, quota, prompt_tokens, completion_tokens,
   request_id, upstream_request_id, `group`, other)
WITH RECURSIVE digit AS (SELECT 0 i UNION ALL SELECT i+1 FROM digit WHERE i<99)
SELECT 2, @fixture_user_id, @fixture_username, 'deepseek-v4-validation',
       @hour_start + (a.i*1000+b.i*10+c.i) MOD 3600, 42, 100, 30,
       CONCAT('qa-load-', @hour_start, '-', a.i*1000+b.i*10+c.i), '', 'default',
       '{"usage_semantic":"openai","input_tokens_total":100,"cache_tokens":90}'
FROM digit a CROSS JOIN digit b CROSS JOIN digit c
WHERE c.i<10;
SELECT ROW_COUNT();
```

测两轮相同请求速率和时长。第一轮回算节点保持空闲，第二轮正常流量开始后通过小时回算 API 提交历史区间，配置足以允许该合成流量通过的日志速率阈值。记录任务真正进入 `running` 至结束的时间，以及它与模拟流量真正重叠的时长。回算后应有 6 个小时、60 万笔、7800 万 Token、2520 万原始额度的汇总，旧日志和原始额度不变。比较相同吞吐量的请求延迟和失败数，并核对日志库读量及连接等待。此场景用于测正在扫库时的压力，生产峰值及回算跨度仍按发布环境验收。

### 上线回算范围

为上线前后需要覆盖的历史区间留存日志范围、原看板、对账笔数和额度快照。源日志确认齐全后，由 Root 在对账单选择「历史回算」，提交已结束且消费日志完整的日期范围，起止日都纳入。独立节点在允许窗口内认领，先按小时重算看板，再按天补齐对账 Token。两步使用任务启动时同一个日志 ID 上限。按任务 ID 检查看板和对账各阶段的完成情况、跳过原因及游标，逐段核对再扩大时间范围。缺少原始日志时保留已记录的对账费用和可验证的历史数据。

### 停机续跑

1. 停止回算节点，正常网关继续接收测试流量。通过 API 提交任务，确认一直处于 `pending`，且任务没有 `locked_by`。再启动回算节点，确认它认领该任务。
2. 在单独、可丢弃的 MySQL 夹具中选择两个原始日志齐全的小时。给 `dashboard_rebuilt_quota_data` 安装测试触发器，仅在插入第二小时的行时 `DO SLEEP(40)`。提交两小时回算，通过 `GET /api/system-task/:task_id` 等到 `status=running`、`state.rebuilt_hours=1` 且 `state.next_start_timestamp` 指向第二小时。此时强制终止回算节点，保留网关，执行固定正常请求和账务快照校验。
3. 等任务租约过期、网关将旧任务标为失败，确认 `state` 中的检查点仍保留，且库里只有第一小时的结果。删除测试触发器，从 `state.next_start_timestamp` 提交剩余区间并启动新回算节点。检查新任务只回算第二小时、两小时都各有一份汇总、原始日志和对账归档仍在、用户及令牌没有被历史任务扣费。测试触发器仅用于这个故障注入场景。

## 6. 停止、放行与回滚复验

- **停止继续轮转**。出现账务差额、重复扣费、授权泄漏、生产连通风险、日志 ID 串单、已知异常分类失真、历史缺行被覆盖、原始日志/原小时被改写、迁移失败，或者错误率、延迟、数据库压力超出发布单事前约定的阈值。收集版本和请求/任务 ID、测试账务、实例与路由证据，再执行测试环境的恢复动作。
- **放行**。目标环境原有批量配置下的扣费对照、双版本并发、目标版本 API 和 Chrome、正常及异常 CSV、独立节点回算、双任务高峰保护、对账补算、回滚演练皆留证且达标。第 2 项已知停机退款行为和第 3 项混跑窗口的暂停措施按上文记录。历史数据维度只核对能证实的账号、渠道、模型和合计。回算开启条件须单独确认。
- **验证可回滚**。先暂停提交历史任务和人工导入导出，记录在途任务并等待进入终态，再停止独立回算节点。逐个摘流候选网关，等待在途请求结束并正常关停，确认最后一批看板汇总入库。用已发布的旧镜像及该节点原有角色和配置启动，沿用同一主库和日志库。验证健康、流式请求和账务后再恢复该节点流量。原 `quota_data` 与原 `logs` 保留，`dashboard_token_corrections`、`dashboard_token_backfill_states`、`dashboard_rebuilt_quota_data` 和 `dashboard_rebuilt_quota_hours` 一并保留，不执行反向删表或覆盖回填。保留原对账归档和新增 Token 列。用上节只读 SQL 比对原表、历史明细和余额。旧版看板回到原桶口径 40 / 260，旧版对账单仍读同一笔数和费用。使用旧版再次执行固定正常请求并核对使用日志、账号与令牌差额。恢复候选后查询同两个小时，应可读到已有修正且无重复记录。若旧版无法启动或无法写入，使用预先演练过的测试恢复点，记录失效环节。

## 本地工具验证

- 工具可使用 Python 3.9。本机以 MySQL 8.4.11 隔离双库验证完整历史、缺行历史和现有对账 XLSX。独立节点高流量暂停、低流量续跑的样本合计 600 笔正常调用，每笔只有一条消费记录。强制退出验证了已发布小时和下一小时进度的保留，回算节点停止期间网关处理了 30 笔正常调用。
- 同一个候选版本回算六小时共 60 万条合成历史日志，耗时约 60 秒。空闲及回算场景各发 450 笔、每秒 25 笔，均全部完成，每笔仅计费一次。其中约 16 秒与工作节点执行重叠。两轮 P95 为 15.83 / 14.76 毫秒，P99 为 17.10 / 15.96 毫秒。生产规模下的吞吐和时长由发布环境复验。
- 本机 Chrome 已验证登录、Playground、审计、日志详情和明细 CSV。浏览器测试使用独立的 SQLite 夹具。
- 测试环境的实际滚动、两版本同时入账、线上测试百炼连通与回滚演练须在发布窗口按上述步骤留证。
