# Docker 控制面运行手册

控制面运行在 Linux/WSL 宿主侧。动态实例使用 Docker daemon、本地镜像和 SQLite，入口绑定到 IPv4 loopback。请求示例见 [项目 README](../../README.md) 和 [控制面 API](API.md)。

<a id="preset-images"></a>

## 准备本地镜像

在仓库根目录预先构建所需镜像。DockerRuntime 按实例环境检查本地镜像及固定入口镜像，非空出口白名单还需要出口镜像。创建过程中使用预检获得的镜像 ID。

```bash
docker build -t agent-sandbox-basic:dev ./sandbox_agent
docker build --build-arg RUNTIME_BASE_IMAGE=python:3.12.15-alpine3.23 \
  -t agent-sandbox-python:dev ./sandbox_agent
docker build --build-arg RUNTIME_BASE_IMAGE=node:24.22.0-alpine3.23 \
  -t agent-sandbox-node:dev ./sandbox_agent
docker build -t agent-sandbox-proxy:dev ./ingress_proxy
docker build -t agent-sandbox-egress:dev ./egress_proxy
```

basic 使用 Dockerfile 内的 Alpine 3.22。Python 和 Node 镜像复用同一个 Go Agent，包含相应解释器和包管理器。Alpine 使用 musl，依赖原生扩展的包需要单独验证兼容性。

<a id="custom-environments"></a>

### 自定义环境

由维护者预先构建受信镜像，在 `.env` 的 `AGENT_SANDBOX_ADDITIONAL_ENVIRONMENTS` 中用 JSON 对象注册环境名和镜像引用。示例可填写 `AGENT_SANDBOX_ADDITIONAL_ENVIRONMENTS='{"tools":"agent-sandbox-tools:dev"}'`。镜像需提供 `/usr/local/bin/agent`、`sandbox` 用户、`/workspace`、wget 和 Agent 健康接口。业务请求只提交注册名。修改注册表影响新建实例及未来工作区兼容性检查，已有资源仍通过原标签查询和删除。示例中的 `tools` 基于 basic 镜像，测试用标记位于镜像内。

```bash
docker build -t agent-sandbox-tools:dev examples/custom-environment
cd control_plane
PYTHONPATH=.. uv run --locked uvicorn custom_environment_app:create_app --factory --app-dir ../examples/custom-environment \
  --host 127.0.0.1 --port 18083
```

`PYTHONPATH=..` 允许示例入口导入仓库中的控制面。示例应用、镜像定义和环境约束见 [自定义应用](../../examples/custom-environment/custom_environment_app.py) 与 [固定运行配置](DESIGN.md#资源上限与固定安全配置)。

## 启动和配置

在 `control_plane/` 执行 `uv sync --locked`，并从 `.env.example` 准备 `.env`。管理员认证默认关闭。启用时在 `.env` 设置 `AGENT_SANDBOX_AUTH_ENABLED=true` 并填写 `AGENT_SANDBOX_API_KEY`，调用终端使用同一个 key。启动单 worker。

```bash
uv run --locked uvicorn control_plane.app:app --app-dir .. --host 127.0.0.1 --port 18083
```

应用从固定的 `control_plane/.env` 读取配置。常规配置的缺项或空值使用默认值。资源预算须省略或填写正整数。`AGENT_SANDBOX_RUNTIME` 默认 `docker`，其他值会阻止启动。`AGENT_SANDBOX_DATABASE_PATH` 可指定数据库，相对路径以 `control_plane/` 为基准。认证、超时、回收、恢复、容量和镜像映射的格式见 [环境文件模板](../../control_plane/.env.example)。

### 配置新实例的入口认证

`AGENT_SANDBOX_INSTANCE_AUTH_ENABLED` 默认 `true`，独立于控制面管理员认证。要在可信本机使用匿名入口，先按上文构建新版 `agent-sandbox-proxy:dev`，在 `control_plane/.env` 将该项设为 `false`，重启控制面后创建实例。查询新实例的 `/endpoint` 应看到 `auth_required: false` 和 `access_token: null`，后续请求选择“无认证”。恢复为 `true` 并重启后，新实例再次使用 Token。两个方向的切换都只影响新建实例。代理镜像缺少匿名模式能力时创建会失败。

## 切换 HTTP 响应协议

控制面和 Agent 的 JSON 响应统一为整数 `code`、`message`、`data`。旧客户端应改为检查 HTTP 状态，从 `data` 解包结果，并用 200 与 `data: null` 确认无返回值的成功。后台提交和取消同样返回 200，实际任务进度由任务 ID 和快照状态表达。旧 `error.code` 调整为状态分类，只有约定的实例就绪暂态错误携带 `data.reason`。详见 [控制面 API](API.md#响应协议迁移) 与 [SDK 错误兼容](../sdk/python.md#错误重试与取消)。

1. 先构建所用的 basic、Python、Node 和自定义 Agent 镜像，以及 `agent-sandbox-proxy:dev`。每个自定义镜像都应包含本版 Agent。按上文命令更新预制镜像，随后部署新控制面与 SDK。
2. 已有动态实例继续运行启动时固定的镜像 ID。旧 Agent 仍发送裸 JSON，旧入口仍发送旧的代理错误格式。升级后的主动就绪检查会拒绝旧 Agent 健康响应。对旧实例先用匹配旧协议的客户端备份所需文件，随后用新镜像创建实例并重新获取 endpoint 和 Token。控制面的查询、续期、暂停、恢复和删除使用升级后的管理协议。
3. 独立工作区要求原不可变镜像 ID。跨 Agent 镜像版本时，从旧实例导出所需文件，给新镜像创建新的工作区并恢复文件。旧工作区的身份和现有文件可继续按原归属管理。

SSE 已开始的事件、文件下载的字节格式、用户应用响应及 Egress HTTP/CONNECT 代理协议保持各自的原有格式。

## 数据库初始化

控制面取得实际数据库路径的 RunLock 后，在写事务中将空库初始化为 schema 9。已有数据库必须是 schema 9，并通过完整 DDL、外键和预留记录校验。打开 v8 或其他版本时启动失败，原文件保持完整。管理 v8 实例须使用原版本控制面及原库。如需启用独立的新库，在 `control_plane/.env` 中将 `AGENT_SANDBOX_DATABASE_PATH` 指向新路径；旧实例仍归原数据库管理。

## 同库资源预算

在 `control_plane/.env` 独立设置下列上限，重启控制面后生效。启用的每一项都必须是正整数，留空会阻止启动。删除或注释某一项即可取消该维度的限制。

| 配置 | 统计单位 |
| --- | --- |
| `AGENT_SANDBOX_BUDGET_CPU_MILLIS` | CPU 毫核，1000 表示一个 CPU |
| `AGENT_SANDBOX_BUDGET_MEMORY_MIB` | 内存 MiB |
| `AGENT_SANDBOX_BUDGET_PIDS` | 所有受管容器的 PID 限额之和 |
| `AGENT_SANDBOX_BUDGET_CONTAINERS` | 受管容器个数 |

每次创建的预留为主容器、入口代理和所需出口代理的配置上限之和。默认规格占用 1500 毫核、320 MiB、96 个 PID 和 2 个容器。非空域名白名单再占用 500 毫核、128 MiB、32 个 PID 和 1 个容器。例如容器预算为 4 时，两个默认实例正好用满；一个带出口的实例创建后还剩 1 个容器，无法再创建默认实例。每个启用维度都必须容纳新请求。暂停、CPU 空闲、到期等待回收均沿用原预留。调低预算后已有实例继续运行。

预算覆盖使用该数据库创建的实例。独立工作区卷、已保留卷的磁盘空间、其他数据库及宿主机上的其他工作负载均在本预算的统计范围之外。即使关闭全部预算，新创建也会记录完整成本，便于以后启用。

出现 `sandbox resource budget exceeded` 时，可用只读 SQLite 连接打开实际配置的数据库，执行以下查询。第一列给出未知成本的条数，其他四列是已知预留之和。空表的已知合计为零。

```sql
SELECT COUNT(*) - COUNT(cpu_millis) AS unknown_count,
       COALESCE(SUM(cpu_millis), 0) AS cpu_millis,
       COALESCE(SUM(memory_mib), 0) AS memory_mib,
       COALESCE(SUM(pids), 0) AS pids,
       COALESCE(SUM(containers), 0) AS containers
FROM resource_reservations;
```

启用任一预算且 `unknown_count > 0` 时，新建会被拒绝。可用以下查询定位成本未知的预留，按原事务核实资源并通过正常删除或回收完成清理。

```sql
SELECT sandbox_id, transaction_id FROM resource_reservations WHERE cpu_millis IS NULL;
```

删除可能先于正在执行的创建返回。按实例 ID 和原事务 ID 查询 `resource_reservations` 可看到仍占用的额度。创建线程收尾并按原身份清理后自动释放。若迟到创建的补偿失败，待 Docker 可用后重试该实例的 DELETE；控制面会依据保存的原事务重新核验。重启会保留这些预留。

若进程中断或 Docker 创建应答丢失，`creating = 1` 表示控制面仍缺少创建收尾证据。用户持有的完整 pending 实例可走下文的离线恢复。池持有的实例由预热池任务核验和清理。其他情况保留预留及现有记录，删除可能返回 409。需要人工核实时，先停止使用该库的控制面，备份数据库，记录原实例 ID、事务 ID 和 Docker 操作证据。只有核实原创建调用已经结束，且 Docker daemon 不会再执行该事务的迟到写入，才可在持有该库 `SQLiteRunLock` 的离线维护会话中调用 `SQLiteLifecycleStore.settle_creation(sandbox_id, transaction_id, cleaned=False)`。此操作保留全部额度。随后重启控制面并重试原实例 DELETE，由 Runtime 执行精确清理和复查。若只能确认没有运行中的控制面或一次 Docker 查询为空，继续保留预留。

## 固定容量预热池

在 `control_plane/.env` 设置 `AGENT_SANDBOX_WARM_POOL_SIZE=1` 并重启控制面，即会后台准备一个待领取实例。默认 0，范围 0～1024。需要本地 basic 和入口代理镜像，并保持 `AGENT_SANDBOX_INSTANCE_AUTH_ENABLED=true`。每个池成员占用一个实例名额、1500 毫核、320 MiB、96 个 PID 和两个容器的预算。若希望交付一个实例后还能立即补出一个，为两份成本留足容量。

普通创建请求在有效规格为 basic、默认 CPU 和内存、私有默认卷及空出口白名单时可以命中。用户 TTL 从领取时开始。池空、显式复用工作区或其他规格走冷创建，沿用创建并发、实例数和预算错误。后台最多同时准备一个实例，失败后从 0.5 秒开始退避，最长 30 秒。

可只读查看池归属及状态，不涉及入口凭据：

```sql
SELECT sandbox_id, transaction_id, state, ready_at_us FROM warm_pool_entries ORDER BY sandbox_id;
```

| 状态 | 运维含义 |
| --- | --- |
| `preparing` | 正在创建或核验 Docker 资源、入口和 Agent 认证。 |
| `ready` | 已通过核验。`ready_at_us` 是最近核验时间（UTC 微秒）。 |
| `cleaning` | 正在按原事务清理资源，名额和预算仍被占用。 |

后台每 30 秒发起一轮复核，逐个检查就绪成员。领取只接受最近 60 秒的核验结果。领取成功后该行消失，原资源预留继续计费，实例进入公共列表并按原生命周期管理。

控制面重启会重新核验未交付实例。将大小设为 0 或关闭新实例认证后重启，会排空池持有的资源及其私有卷。清理或创建结果仍不明确时，后台保留归属和预留并重试。可核对该事务的 Docker 资源及 `warm_pool_retry` 日志。

真实验收使用本地两个镜像、独立临时库和测试自己的 Docker 资源，在 `control_plane/` 执行 `RUN_DOCKER_INTEGRATION=1 uv run --locked pytest -q tests/integration -k warm_pool`。用例实际领取原容器、通过 SDK 执行命令并检查补池。

## 自适应预热容量与前台队列

在 `control_plane/.env` 中选择容量模式。以下固定配置始终以 1 个待领取实例为目标，创建槽满时沿用立即拒绝：

```dotenv
AGENT_SANDBOX_WARM_POOL_SIZE=1
AGENT_SANDBOX_CREATE_QUEUE_SIZE=0
```

以下配置启用自适应模式，从 0 个开始，至多保有 3 个待领取实例。创建槽满时可让最多 8 个前台请求各等 5 秒：

```dotenv
AGENT_SANDBOX_WARM_POOL_MIN_SIZE=0
AGENT_SANDBOX_WARM_POOL_MAX_SIZE=3
AGENT_SANDBOX_WARM_POOL_WINDOW_SECONDS=30
AGENT_SANDBOX_WARM_POOL_MIN_SAMPLES=3
AGENT_SANDBOX_WARM_POOL_COOLDOWN_SECONDS=60
AGENT_SANDBOX_CREATE_QUEUE_SIZE=8
AGENT_SANDBOX_CREATE_QUEUE_TIMEOUT_SECONDS=5
```

最小和最大容量须成对配置，满足 `0 ≤ min ≤ max ≤ 1024`。提供这两项时使用自适应目标，省略时使用固定大小。队列可单独启用。关闭实例认证后只走冷创建，已保存的池成员由后台排空。

| 窗口观察 | 容量决策 |
| --- | --- |
| 连续两个完整窗口，各有至少 3 个兼容前台请求，且各有至少 1 个首次未命中 | 若能容纳新的目标，加 1 |
| 连续两个完整窗口都没有兼容请求 | 减 1，最低到配置的最小值 |
| 样本不足、尚在冷却期或已到边界 | 维持当前目标 |
| 实例名额或已配置预算不够，或数据库无法证明余量 | 抑制扩容，实际创建仍需通过 SQLite 原子准入 |

示例采用默认的 30 秒窗口、3 个样本和 60 秒冷却。窗口最短为 0.001 秒，最小样本须为正整数，冷却可设为 0。只有启用认证、有效规格与预热规格相同的前台请求参与统计。目标为 0 时仍记录需求。每个兼容请求只记录一次首次领取机会。并发请求依次领取已有 Ready 成员时，各自记为命中；确认当前没有可领成员时记为未命中。排队后重试领取不会增加样本。

在控制面日志配置中为 `control_plane.services` 启用 INFO 级别输出。日志 `warm_pool_window` 给出请求数、命中、未命中及当前目标，`warm_pool_decision` 给出原目标、新目标和原因。`sustained_misses` 和 `idle` 分别表示持续未命中和空闲；`capacity` 表示余量不足，`capacity_unknown` 表示预留成本未知或无法读取可信的容量快照。`create_queued` 记录等待深度，`create_rejected` 记录拒绝原因及当时的队列深度。

调整使用进程内单调时钟，两次变更至少相隔一个冷却期。若后台操作跨过多个窗口，恢复调度时按最近两个完整窗口判定一次，每次最多调整 1 个实例。重启后从最小目标重新采样，后台按 SQLite 中的归属核对已有资源。

所有通过规格校验的前台创建都可等待冷创建槽位。槽位释放时按到达顺序分配。出现 Ready 时优先唤醒最早的兼容请求，所以队首若需要自定义环境，后面的 basic 请求仍能领取。已有前台等待者优先于新补池。等待本身不分配 ID、占用工作区或扣预算。等待取消、到期或停机后退出队列，已开始的领取或冷创建沿原事务收尾。若 SQLite 实际准入报告预算或实例名额用尽，该次创建直接返回相应的容量错误。

在 `control_plane/` 运行 `RUN_DOCKER_INTEGRATION=1 uv run --locked pytest -q tests/integration -k 'adaptive_pool or warm_pool'` 可验证两种模式的真实容器交付。自适应用例在独立库中驱动窗口，并在缩池后通过原实例执行命令。

## 离线恢复单个 pending 实例

可先通过 [pending 诊断接口](API.md#get-v1sandboxessandbox_idpending-inspection) 查看资源。随后停止使用该数据库的控制面进程，保留目标的 Docker 容器、网络和工作区。在仓库根目录执行，下例的 ID 应替换为实际目标。

```bash
SANDBOX_ID=sbx_0123456789abcdef0123456789abcdef
uv run --project control_plane --locked python -m control_plane.ops.recover_pending --sandbox-id "$SANDBOX_ID"
```

命令使用控制面的 `.env` 和数据库路径，非阻塞获取同一把 RunLock。数据库缺失、为空或 schema 不兼容时，现有 Store 查询会失败。确认时重新核验原事务的 Docker 资源、就绪状态、工作区绑定、入口和凭据，随后重读记录并检查期限。提交将目标的 `management_state` 改为 `active`，版本递增一次，并在原预留上确认创建已收尾。原期限、入口、凭据和工作区占用继续沿用。确认恢复后重启控制面，可通过实例列表、详情和入口接口继续管理原实例。

正常运行的命令向标准输出写一条 JSON。确认恢复退出码为 0，跳过或失败为 1。参数错误在读取配置前退出，退出码为 2，用法说明写入标准错误。

```json
{"sandbox_id":"sbx_0123456789abcdef0123456789abcdef","outcome":"recovered","reason":"recovered"}
```

| `outcome` | `reason` | 后续处理 |
| --- | --- | --- |
| `skipped` | `sandbox_not_found`、`sandbox_not_pending` | 核对 ID 和当前状态。已是 `active` 时重复运行会跳过。 |
| `skipped` | `sandbox_expired`、`sandbox_not_ready` | 核对原期限和 Agent 健康状态。 |
| `skipped` | `resources_partial`、`resources_not_found`、`resource_ownership_conflict` | 使用诊断接口核对当前资源。 |
| `skipped` | `workspace_binding_conflict`、`sandbox_identity_mismatch`、`sandbox_endpoint_unavailable`、`sandbox_endpoint_auth_unavailable` | 核对原工作区绑定、实例身份和入口。 |
| `skipped` | `pending_record_changed` | 重读目标，确认当前记录和版本。 |
| `failed` | `control_plane_busy` | 控制面或另一个运维进程正在持锁。待它退出后再执行。 |
| `failed` | `control_plane_lock_failed`、`control_plane_configuration_invalid`、`sandbox_metadata_unavailable`、`docker_unavailable` | 检查本机锁、`.env`、已初始化的 schema 9 数据库或 Docker daemon。 |
| `failed` | `sandbox_query_failed`、`sandbox_recovery_failed` | 本次核验失败。用诊断接口复查目标资源与归属。 |
| `failed` | `pending_activation_uncertain`、`pending_recovery_interrupted` | 重新查询实际管理状态。提交可能已经完成。 |

按 Ctrl+C 时，运行锁保留到已启动的工作收尾。SQLite 修改已经确认或结果不明时，先查看实际记录，重试仍受原事务、版本和 `pending` 状态约束。

## 隔离验收

默认测试依赖临时 SQLite、假 Runtime 和假 Docker 客户端。本地 loopback 测试需要能绑定端口。默认套件和编译检查见 [项目 README](../../README.md)。

真实集成使用预构建的 Agent、入口、语言、自定义和出口镜像。请在 Docker daemon 可用且允许创建本次唯一资源的环境执行。测试以原 ID 和完整标签核验清理归属；临时数据库与开发数据库分离。

```bash
cd control_plane
RUN_DOCKER_INTEGRATION=1 uv run --locked pytest -q -m docker_integration tests/integration
```

该套件覆盖创建、就绪、入口、命令、SSE、文件、Python、Node、自定义环境、TTL、暂停恢复、重启、应用端口、工作区复用和默认直连拒绝。需要验证白名单实际 HTTP/HTTPS 可达时，额外设置 `RUN_EGRESS_PUBLIC_INTEGRATION=1` 并重跑。这需要 DNS 及相应公网目标可用。若正向目标不可达，应报告结果；本地拒绝和 healthy 状态各有独立语义。

SDK 端到端使用独立临时 SQLite、loopback 端口与本次唯一 Docker 资源。在隔离控制面的 `.env` 中开启认证并配置本次管理员 key，在 SDK 测试进程的环境中传入同一个 key。在 `sdk/python/` 执行以下命令。临时控制面 URL 和客户端 key 由调用环境提供。

```bash
RUN_SDK_INTEGRATION=1 SDK_TEST_ISOLATED=1 uv run --locked pytest -q -m sdk_integration
```

SDK 端到端验证需要 `SDK_TEST_CONTROL_URL` 与 `SDK_TEST_API_KEY`。测试结束后核对本次实例、网络、容器和卷的精确身份及归属，再处理本次残留。

## 受控 HTTP 服务入口

应用进程监听容器内 `0.0.0.0` 的许可端口（1024–65535，排除 8080）。通过管理 API 获取 `/v1/sandboxes/{id}/services/{port}/endpoint`，再按响应的认证方式请求带前缀的 URL。入口使用 Docker DNS 解析同实例的 `sandbox` 地址，在转发前移除认证和转发相关请求头。若应用无响应，先用实例入口的 Agent 命令确认进程仍在运行、监听地址及实际端口。路径前缀、静态资源、重定向与 Cookie 由应用适配。更多错误和请求示例见 [服务入口 API](API.md#查询受控-http-服务入口)。
