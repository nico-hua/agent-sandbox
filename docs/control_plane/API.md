# Control Plane HTTP API

本文档描述 WSL 宿主侧控制面的 HTTP 接口。HTTP 层负责请求解析、错误映射、只读超时和响应，运行时调用统一经过 `SandboxService`。`/healthz` 直接返回进程健康。实现见 [健康路由](../../control_plane/api/health_router.py)、[实例路由](../../control_plane/api/sandbox_router.py)、[工作区路由](../../control_plane/api/workspace_router.py)、[错误映射](../../control_plane/api/errors.py) 和 [应用装配](../../control_plane/app.py)。架构、存储和 Docker 资源行为见 [控制面设计](DESIGN.md)。

## 1. 服务边界

Control 与容器内 Go Agent 是独立进程。Control 管理 Docker sandbox 的生命周期并交付经过核验的本机入口。调用方直接向入口代理发送命令、文件、SSE 和应用 HTTP 请求。请求协议见 [Sandbox Agent API](../sandbox_agent/API.md)。

本地开发默认使用：

```text
http://127.0.0.1:18083
```

Control 可通过 `.env` 启用单管理员 Bearer API key，默认关闭。控制面仅监听本机地址。Docker socket 只供宿主侧 Control 使用，不能挂载进 sandbox 或入口代理。

### 认证

控制面默认关闭管理员认证。开启后仅精确 `GET /healthz` 允许匿名访问。`/readyz`、所有实例与工作区 API、未知路径及错误方法均先检查认证，再执行路由、参数校验、请求体读取或业务调用。`HEAD /healthz`、`/healthz/` 及编码变体也会校验认证。`/docs`、`/redoc`、`/openapi.json` 均关闭。

在 `control_plane/.env` 设置 `AGENT_SANDBOX_AUTH_ENABLED=true` 和 `AGENT_SANDBOX_API_KEY` 即可开启认证。key 必须为 1～128 个 ASCII `[A-Za-z0-9_-]` 字符。调用方只发送一个 Authorization header。详见 [启动配置](DESIGN.md#控制面认证与启动配置)。

```text
Authorization: Bearer <api_key>
```

scheme 不区分大小写，`Bearer` 后恰好一个普通空格；重复 header、逗号列表、额外空白、空 key 或非法字符均拒绝。不接受 query、cookie 或请求体中的 key。缺失、无效或错误 key 统一返回 HTTP 401，包含 `WWW-Authenticate: Bearer`：

```json
{"code":401,"message":"authentication required","data":null}
```

认证失败不读取请求体、不调用 Service、Store、Runtime 或 Docker。示例 curl 假设当前终端已安全配置与服务相同的 `AGENT_SANDBOX_API_KEY`，不能另行生成不同值。key 只用于控制面，**不得发送到 Agent endpoint、注入用户命令环境或写入日志**。新动态执行入口默认要求独立实例 Token，见[入口交付](#6-查询本机入口)；单管理员 key 的持有者均可取得实例凭据，不提供租户或资源级授权。

所有 JSON 响应的顶层固定为 `code`、`message`、`data`。`code` 是与 HTTP 状态相同的整数。成功统一返回 HTTP 200 和 `message: "ok"`，业务字段在 `data` 内，无返回值时 `data` 为 `null`。失败通常为 `data: null`，如工作区不存在：

```json
{"code":404,"message":"workspace not found","data":null}
```

底层 Docker 异常、配置路径、数据库路径、SQL、环境变量和调用栈不会写入错误响应。针对单个实例的生命周期存储错误可在 `data.sandbox_id` 中提供诊断 ID，用于定位记录和重试；列表错误不附带实例 ID。已知异常及其子类按固定映射响应，不读取异常消息生成公开文案；未知异常对外返回固定的 500 `internal server error`。默认路由缺失返回 404，方法不匹配返回 405 并保留 `Allow`，框架参数校验返回 400。格式错误的实例或工作区 ID 在对应路由上返回 400。

默认数据库为 `control_plane/.local/lifecycle.sqlite3`，可在 `.env` 中用 `AGENT_SANDBOX_DATABASE_PATH` 指定。认证配置通过后，lifespan 持 RunLock 初始化或核验 schema 9。不兼容的库或初始化失败会阻止启动。导入应用和装配不连接 Docker 或 SQLite。

## 响应协议迁移

调用方应比较实际 HTTP 状态与整数 `code`，成功后从 `data` 读取原业务字段。删除、暂停和恢复以以下响应为成功：

```json
{"code":200,"message":"ok","data":null}
```

按状态处理错误。只有实例就绪接口的约定暂态错误附带失败响应的 `data.reason`，其他错误可带 `data.sandbox_id` 或 `data.workspace_id` 供诊断。旧客户端若期待 HTTP 201、202、204、422、顶层业务字段或 `error.code`，需要按新协议更新。部署、现有镜像及实例的切换步骤见 [运行手册](RUNBOOK.md#切换-http-响应协议)。

| HTTP      | 语义                             |
| --------- | -------------------------------- |
| 400       | 请求格式、参数或字段校验失败     |
| 401 / 403 | 凭据缺少或无效，或访问权限不足   |
| 404 / 405 | 路由或资源不存在，或方法不支持   |
| 409       | 占用、生命周期状态或归属冲突     |
| 413 / 429 | 超过体积上限，或容量已满         |
| 500       | 内部失败、清理失败或提交结果不明 |
| 503 / 504 | 依赖暂不可用、未就绪，或操作超时 |

### JSON 请求体错误

创建沙箱、续期和创建工作区的非空请求体都必须是 JSON 对象。若成功解析的顶层值为 `null`、数组、数字、布尔值或字符串，解析器在调用业务服务前抛出 `TypeError`，HTTP 返回 500。响应只包含固定的错误信息。

```json
{"code":500,"message":"internal server error","data":null}
```

JSON 语法错误、重复字段、NaN/Infinity 及非法对象字段仍返回各接口约定的 400。实际读取量超过 4096 字节时先返回 413。创建沙箱和创建工作区允许空请求体，续期需要请求体。

## 2. 进程健康检查

### `GET /healthz`

检查 Control HTTP 进程自身是否能够处理请求。该接口不访问 Docker。

请求示例：

```bash
curl -i http://127.0.0.1:18083/healthz
```

成功响应为 HTTP 200：

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "status": "ok"
  }
}
```

该接口返回成功不代表运行时后端可用，也不代表任何 sandbox 已就绪。

## 3. Docker 就绪检查

### `GET /readyz`

经 `SandboxService.ping()` 执行一次只读 Docker `ping()`。该接口要求管理员认证，认证失败会在探测前返回。Docker transport timeout 为 0.5 秒。

asyncio 等待预算默认 1 秒。取消时会等待已开始的 SDK 操作和客户端关闭，实际返回用时可能超过等待预算。

请求示例：

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i http://127.0.0.1:18083/readyz
```

探测成功返回 HTTP 200：

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "status": "ready"
  }
}
```

Docker 不可用或权限不足时返回 HTTP 503：

```json
{
  "code": 503,
  "message": "Docker runtime is unavailable",
  "data": null
}
```

根就绪检查超过整体等待期限时返回 HTTP 504，文案为 `Docker readiness check timed out`。

Docker 暂时不可用不会阻止 Control 进程启动，`GET /healthz` 仍可返回 HTTP 200。

## 4. 创建 sandbox

### `POST /v1/sandboxes`

按固定 Docker 安全配置创建一个受管 sandbox。请求方只能通过 `network.allow_domains` 选择精确域名出口策略，不能指定镜像、命令、挂载、任意网络或其他 Docker 参数。

空请求体、`{}` 和 `{"resources":{}}` 均使用默认值；允许按需提供以下字段，省略的字段独立补齐：

| 字段                      | 默认值    | 允许范围与语义                                                                    |
| ------------------------- | --------- | --------------------------------------------------------------------------------- |
| `environment`           | `basic` | 严格 ASCII 环境名；默认注册 `basic`、`python`、`node`，可选服务端额外注册名 |
| `ttl_seconds`           | 1800      | 整数 1～86400；从冷创建开始或领取成功时计算初始期限                                         |
| `resources.cpu_millis`  | 1000      | 整数 100～2000；1000 表示 1 CPU 的使用上限                                        |
| `resources.memory_mib`  | 256       | 整数 128～2048；单位为 MiB，且不提供额外 swap                                     |
| `network.allow_domains` | `[]`    | 最多 32 条 ASCII 域名输入；非空时启用专属出口代理                                 |
| `workspace_id`          | 省略      | `wsp_` 加 32 位小写十六进制，引用空闲且镜像 ID 匹配的显式工作区                 |

数值字段必须为真正的整数，拒绝 0、负数、`null`、布尔值、浮点数、字符串和越界值，不做类型转换。`environment` 必须匹配 `[a-z][a-z0-9-]{0,31}`，不接受空字符串、空白、`null`、大小写变化、Unicode 或非字符串，也不自动转换。语法合法但当前未注册的名称同样返回 400，固定文案为 `invalid sandbox creation options`；拒绝发生在创建额度、ID 分配和 pending 写入之前。顶层只允许 `environment`、`ttl_seconds`、`resources`、`network`、`workspace_id`；`resources` 必须为对象，且只允许 `cpu_millis`、`memory_mib`。未知字段、重复字段、非法 JSON、仅含空白的请求及 NaN/Infinity 均返回 400。上述拒绝不写入生命周期数据或调用 Runtime。

`network` 必须是对象且仅允许 `allow_domains`；省略 `network`、`network: {}` 或空数组均禁用出口代理。拒绝 `network: null`、`allow_domains: null`、非数组、非字符串成员和未知字段。域名与 Go Policy 使用相同规则：严格 ASCII DNS 标签、整体长度与标签长度受限，只允许字母数字及标签内部连字符；统一小写、允许单个末尾根点并去除，去重后排序。不 trim 空白、不做 Unicode/IDNA 转换，不接受 URL、端口、IP、通配符、空标签或下划线；白名单不包含子域名。32 条限制按规范化去重前的输入数量计算，非法请求在写 pending 前返回 400。

创建 sandbox 和显式工作区的接口均有 4 KiB 请求体上限，按实际读取的字节计数。超过上限返回 413，文案为 `creation request body must not exceed 4096 bytes`。请求的 CPU 和内存决定主容器上限，控制面叠加代理成本核对同库预算。环境只能选择当前服务端注册的映射，不能指定镜像、基础镜像构建参数或 entrypoint；代理额度、实际 Docker 网络、权限及其他安全配置保持固定。

请求示例：

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST http://127.0.0.1:18083/v1/sandboxes

# Optional constrained settings; omitted fields retain their defaults.
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST -H 'Content-Type: application/json' \
  -d '{"environment":"node","ttl_seconds":600,"resources":{"cpu_millis":750,"memory_mib":384}}' \
  http://127.0.0.1:18083/v1/sandboxes

# Optional exact-domain egress; does not include www.example.com.
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST -H 'Content-Type: application/json' \
  -d '{"environment":"python","network":{"allow_domains":["example.com"]}}' \
  http://127.0.0.1:18083/v1/sandboxes
```

默认请求创建成功时返回 HTTP 200：

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
    "status": "started",
    "created_at": "2026-10-19T08:00:00Z",
    "expires_at": "2026-10-19T08:30:00Z"
  }
}
```

入口查询核验 Docker 中的原有代理和端口。创建成功表示资源已启动，后续可单独查询实例就绪。

启用预热池后，普通创建请求可直接领取一个已通过认证探测的实例。有效规格须为 `basic`、1000 毫核、256 MiB、空出口域名、未指定工作区且实例认证已开启。显式传入这些默认值同样能命中，TTL 可任选合法值。池为空或规格不匹配时立即尝试冷创建。每个实例只交付一次，后续通过原 endpoint 接口取得凭据。未领取的实例不会出现在列表，按 ID 查询、访问 endpoint 或删除均返回 404。

`created_at` 对冷创建是写入 pending 前的 UTC 时间，对预热实例是领取事务内记录的 UTC 时间。`expires_at = created_at + ttl_seconds`，默认加 1800 秒；两者均使用 RFC 3339 UTC 格式，例如上述以 `Z` 结尾的时间，非零微秒会保留。创建成功后，创建响应与后续查询返回相同初始时间；查询随后采用身份匹配的 SQLite 记录中的当前过期时间。创建和查询响应不新增资源字段，SQLite 按原事务保存各角色合计的资源预留；续期仅修改期限，不调整 CPU 或内存。

冷创建和后台准备时，Service 先插入 `pending`、版本为 0 的 SQLite 生命周期记录，再调用 Runtime。数据库插入失败或 ID 冲突时不创建 Docker 资源；Runtime 成功后还需将同一事务原子确认为 `active`，版本递增，才能返回 200。确认失败或结果不明确时保留诊断记录，不返回创建成功。事务 ID、版本及 `management_state` 均为内部信息，不新增为 HTTP 响应字段。

需要新建 Docker 资源时，Service 非阻塞申请创建额度。`.env` 中的 `AGENT_SANDBOX_MAX_CONCURRENT_CREATES` 配置单个 Service 同时处理的创建数量，默认 2，接受 1～16 的整数。默认队列长度为 0，满额立即返回 429，不生成 sandbox ID、不读取创建时钟，也不写入 pending 或调用 Runtime：

```json
{
  "code": 429,
  "message": "sandbox creation capacity exceeded",
  "data": null
}
```

配置有界队列后，冷创建槽满时所有合法创建请求都可以等待。冷创建槽按 FIFO 分配，就绪实例交给最早兼容的请求。排队期间不分配实例 ID，不占用工作区、凭据或资源预算。等待时限只覆盖排队阶段。队列已满返回 429 `sandbox creation queue full`，等待到期返回 429 `sandbox creation queue wait timed out`，两者均返回 `data: null`。请求被取消时会让出等待位置。参数与示例见[运行手册](RUNBOOK.md#自适应预热容量与前台队列)。

额度覆盖 pending 写入、Runtime 创建、active 确认及失败或取消后的必要补偿；关键收尾完成后才释放，HTTP 等待取消不会提前释放。先校验请求体和创建规格，再检查创建额度。校验拒绝响应不含 `sandbox_id`。查询、健康、endpoint、续期、删除及回收不占创建额度。该限制不限制存量实例数、不预留 CPU/内存、不限制请求速率，也不协调其他 Service、应用、进程或 worker。

受管实例数量由 `.env` 中的 `AGENT_SANDBOX_MAX_INSTANCES` 控制，默认 10，接受 1～1024 的整数。Store 在同一 `BEGIN IMMEDIATE` 事务中检查 `lifecycle_records` 全部记录并写入 pending、实例凭据和可选工作区占用。达到上限时不创建 Docker 资源，返回独立的 HTTP 429：

```json
{"code":429,"message":"sandbox instance limit exceeded","data":null}
```

不包含 `sandbox_id` 或 `Retry-After`，不排队或自动重试；绑定工作区的拒绝不改变占用、凭据或工作区版本。`pending`、`active`、`deleting` 都计数，包括旧无 Token 记录、暂停、停止和到期未完成清理的实例。创建成功不释放名额；只有按原身份和版本成功删除生命周期记录后才释放，明确回滚同理，未知结果和清理失败继续占用。重启从记录恢复计数，降低上限不驱逐已有实例。达到上限后仍可查询、续期、暂停／恢复、删除或回收；确认清理后数量低于上限即可再次创建。

实例数上限也包含池持有的实例。池成员即使失去生命周期行，在确认清理前仍占名额。直接领取沿用已占的名额和预留。SQLite 锁定、损坏或 I/O 失败返回元数据错误。

同库资源预算与实例数在同一 SQLite 写事务内检查。下表列出一次创建会预留的完整成本。

| 角色 | CPU 毫核 | 内存 MiB | PID 数 | 容器数 |
| --- | ---: | ---: | ---: | ---: |
| 主容器 | 请求值，默认 1000 | 请求值，默认 256 | 64 | 1 |
| 入口代理（必需） | 500 | 64 | 32 | 1 |
| 出口代理（域名白名单非空） | 500 | 128 | 32 | 1 |

对于每项已配置的预算，已有持久预留加上本次成本等于上限时允许创建。任一项超过上限，或存在成本未知的旧事务时，整个写事务回滚，Runtime 不执行创建。HTTP 响应为

```json
{"code":429,"message":"sandbox resource budget exceeded","data":null}
```

激活、暂停、续期和 pending 恢复沿用同一份预留。受控删除或补偿按原事务确认清理后释放。生命周期行已消失而 Docker 创建仍可能迟到时，预留继续计费。配置示例和预算查询见[运行手册](RUNBOOK.md#同库资源预算)。

Docker 后端将 `basic`、`python`、`node` 分别映射到 `agent-sandbox-basic:dev`、`agent-sandbox-python:dev`、`agent-sandbox-node:dev`。创建预检所选主镜像和 `agent-sandbox-proxy:dev`；入口镜像必须同时声明认证和服务转发协议版本 1，并按预检实际镜像 ID 创建。仅在白名单非空时额外预检固定 `agent-sandbox-egress:dev`，并使用本轮取得的出口镜像 ID 创建，不要求其他环境镜像存在；主容器使用预检取得的镜像 ID，标签随后变化也不改变选择。缺失或能力不匹配的镜像返回 503 `sandbox image is unavailable`，按原失败证据补偿 pending，不拉取、不构建、不回退。

维护者可在 `.env` 中通过 `AGENT_SANDBOX_ADDITIONAL_ENVIRONMENTS` 追加最多 32 个名称到镜像引用的 JSON 映射，内置的 `basic/python/node` 受保护。配置在装配时复制并冻结。镜像必须预先存在并满足 Agent 镜像契约，不得声明 `/workspace` 外的 VOLUME。预检发现不兼容挂载时返回 503 `sandbox image is unavailable`。删除映射只阻止新的同名创建。配置与示例见 [自定义环境](RUNBOOK.md#custom-environments)。

每次创建专属 internal bridge、ingress bridge、无宿主端口映射的 sandbox 和专属 proxy。默认创建私有 workspace volume，也可绑定独立工作区。sandbox 仅连 internal，以 `sandbox` 为 DNS 别名；proxy 连接两网，仅在 `127.0.0.1` 动态发布 8080，workspace 只挂载给 sandbox。资源带有完整的项目、sandbox ID、事务 ID、受管标记和资源类型标签。所有注册环境均以固定 `/usr/local/bin/agent -listen 0.0.0.0:8080` 启动，运行时分别设置 Entrypoint 和 Cmd，并使用 `sandbox` 用户、`/workspace` 工作目录与相同安全限制；Python 提供 python3/pip，Node 提供 node/npm，不在启动时联网安装包。镜像构建和 Alpine 兼容边界见 [Docker 实现](RUNBOOK.md#preset-images)。

启用出口时额外创建专属 `egress` 容器，连接本实例已有的 internal 与 ingress 网络，内部别名为 `egress`，不发布宿主端口且无挂载。仅 sandbox 注入 `HTTP_PROXY`/`http_proxy`、`HTTPS_PROXY`/`https_proxy` 为 `http://egress:18084`，`NO_PROXY`/`no_proxy` 为 `localhost,127.0.0.1,::1`。环境变量用于兼容客户端；调用方仍须显式配置不读取代理环境的客户端，HTTPS 由客户端正常校验证书，无透明代理或直连回退保证。

新资源都带版本化不可变策略标签；新旧实例、标签一致性和清理语义见 [Docker 设计](DESIGN.md#network-policy)。创建、查询和 endpoint 响应不回显网络策略，SQLite 不增加策略字段；启用实例缺失、停止或不健康的 egress 不能返回状态 ready，实例 readyz 也不能成功。endpoint 仍只表示入口可用，不保证公网可达；出口故障不会触发自动修复或切换网络。

创建、状态与 endpoint 响应结构不增加环境字段，SQLite 不保存环境选择；后续操作按真实资源和归属管理，不能按当前镜像映射推断、重建或更换已有实例。续期与 pending 确认恢复不切换环境、不重置初始 TTL。

运行时直接使用 Service 计算好的时间，将同一组 `io.agent-sandbox.created-at`、`io.agent-sandbox.expires-at` 标签写入本次全部资源，不重新取时。时间标签属于初始生命周期元数据，不替代完整归属标签。

SQLite 与 Docker 没有跨系统原子事务。Runtime 明确完成失败回滚后，Service 按原事务 ID 和版本清理预写记录；回滚不完整或结果不明确时保留记录。数据库有记录不表示实例已经创建成功或仍存在。SQLite 写入期间取消会等待最终提交结果；已提交而尚未开始 Runtime 时先补偿元数据，不能因取消异步等待就假定写入已停止。创建与补偿的首次、重复取消都等待关键收尾并读取后台异常。

### 绑定与顺序复用

创建实例时可传入已创建的独立工作区。以下示例使用默认环境 `basic`，且工作区也按该环境创建。见[创建独立工作区](#11-创建独立工作区)。

```bash
# WORKSPACE_ID 取自创建独立工作区响应的 data.workspace_id。
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST -H 'Content-Type: application/json' \
  -d "{\"workspace_id\":\"$WORKSPACE_ID\"}" http://127.0.0.1:18083/v1/sandboxes
# SANDBOX_ID 取自上一步响应。删除该实例后，其他实例即可绑定同一工作区。
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X DELETE "http://127.0.0.1:18083/v1/sandboxes/$SANDBOX_ID"
```

`POST /v1/sandboxes` 增加可选 `workspace_id`，显式 null、非法 ID 和类型返回 400。省略时继续创建原有私有卷，创建及查询响应不添加 `workspace_id: null`。显式绑定成功时，创建及查询响应附加 `workspace_id`。首次工作区创建保存的主镜像 ID 必须与本次所选环境解析结果完全相同；仅环境名称相同或基础发行版相同不足以保证兼容。镜像标签变动或不同镜像返回冲突，已有实例管理不依赖当前注册表。

独占占用与 pending 生命周期记录在同一 SQLite 事务提交；创建失败或取消只有在实例清理及记录删除完成后才释放占用。删除实例、到期回收和创建补偿均保留显式工作区。显式绑定实例的 `DELETE ...?delete_workspace=true` 返回 409 `workspace must be deleted separately`，且不开始删除；先删除实例释放占用，再单独删除工作区。实例删除失败时占用保留，不能交给新实例；控制面重启仍从 SQLite 恢复占用。

### 创建错误

| HTTP 状态码 | `message`                                            | 含义                                                          |
| ----------- | ------------------------------------------------------ | ------------------------------------------------------------- |
| 400         | `invalid sandbox creation options`                   | JSON 语法或对象内容无效                                       |
| 413         | `creation request body must not exceed 4096 bytes`   | 实际请求体超过 4096 字节                                      |
| 429         | `sandbox creation queue full` | 前台等待队列已满 |
| 429         | `sandbox creation queue wait timed out` | 等待槽位或兼容就绪实例超时 |
| 429         | `sandbox resource budget exceeded` | 本次创建超过同库资源预算，或启用预算时存在未知成本 |
| 429         | `sandbox instance limit exceeded` | 同库受管实例数已满 |
| 429         | `sandbox creation capacity exceeded`                 | 正在处理的创建数量满额，立即拒绝且未分配 sandbox ID           |
| 409         | `sandbox resource conflict`                          | 生成的资源与已有资源冲突                                      |
| 503         | `sandbox image is unavailable`                       | 所选预制主镜像、入口镜像或已启用的出口镜像不存在              |
| 503         | `sandbox lifecycle metadata is unavailable`          | 领取、预写或激活失败。未取得实例 ID 时 data 为 null |
| 409         | `sandbox lifecycle metadata conflict`                | 预写或激活身份、版本冲突，含 sandbox ID                       |
| 500         | `internal server error`                              | 请求体成功解析为非对象 JSON                                   |
| 500         | `sandbox creation failed`                            | 创建失败，但本次已记录资源已完成回滚                          |
| 500         | `sandbox creation failed and cleanup was incomplete` | 创建失败且本次资源未能全部回滚                                |
| 500         | `sandbox creation outcome is uncertain`              | Runtime 创建结果不明确，保留记录，含 sandbox ID               |
| 500         | `sandbox lifecycle metadata cleanup failed`          | 创建回滚或写入取消后的元数据补偿失败，含 sandbox ID           |

普通创建错误示例：

```json
{
  "code": 500,
  "message": "sandbox creation failed",
  "data": null
}
```

回滚不完整时，`data.sandbox_id` 提供实例 ID，便于人工定位本项目管理的残留资源：

```json
{
  "code": 500,
  "message": "sandbox creation failed and cleanup was incomplete",
  "data": {
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef"
  }
}
```

## 受管实例分页列表

### `GET /v1/sandboxes?limit=20&cursor=...`

要求管理员认证，返回 `200`，设置 `Cache-Control: no-store`。`limit` 默认 20，只接受十进制整数 1～100；省略 `cursor` 表示第一页。空值、重复或未知参数、损坏、超长或未知版本游标统一返回 400，文案为 `invalid sandbox list parameters`。认证先于参数解析。

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "items": [
      {
        "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
        "management_state": "pending",
        "created_at": "2026-11-05T01:02:03.123456Z",
        "expires_at": "2026-11-05T01:32:03.123456Z",
        "workspace_id": null
      }
    ],
    "next_cursor": null,
    "managed_count": 1,
    "max_instances": 10
  }
}
```

数据仅来自生命周期数据库，包含用户持有的 `pending`、`active`、`deleting` 及到期未清理记录。`management_state` 与单实例的运行 `status` 不同：记录存在不证明 Docker 资源存在，`active` 不代表运行中或 Agent 就绪。`workspace_id` 未绑定时显式为 `null`。不查询 Runtime、Agent 或 endpoint，也不读取事务身份或执行凭据，不补充数据库没有保存的环境与资源规格。

每页按公开的 `created_at`（整数微秒）、`sandbox_id` 升序排列，SQL 最多读取 `limit + 1` 行，使用最后一条返回记录的位置生成下一页游标。没有后续记录时 `next_cursor` 为 `null`。游标格式为 `v1.` 加无 padding 的 URL-safe Base64，内容是紧凑 JSON `[created_at_us, sandbox_id]`，最多 256 个 ASCII 字符；只用于定位，不是认证凭据。请原样传回，不自行修改。锚点记录删除后仍可按位置继续。

`managed_count` 与本页在同一 SQLite 读事务获取，只统计公共列表可见实例。池持有的实例另占容量，因此即使列表未满，冷创建也可能触发上限。`max_instances` 是当前服务端上限，调低配置后允许 `managed_count > max_instances`。多次翻页不共享快照，并发创建或删除可能改变后续页面；列表不自动清理或释放额度。Docker 不可用时，只要数据库可读仍可列出。

| HTTP 状态码 | `message`                         | 含义                                                                      |
| ----------- | ----------------------------------- | ------------------------------------------------------------------------- |
| 400         | `invalid sandbox list parameters` | 非法列表参数                                                              |
| 401         | `authentication required`         | 未通过管理员认证                                                          |
| 503         | `sandbox list is unavailable`     | 存储不可读，固定文案 `sandbox list is unavailable`                      |
| 504         | `sandbox list query timed out`    | 超过 `sandbox_query_timeout`，固定文案 `sandbox list query timed out` |

存储失败和超时不返回空成功列表，不披露路径、SQL 或底层异常。

最小操作顺序（从列表选定需要处理的 ID 后，再显式查询、删除）：

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" \
  'http://127.0.0.1:18083/v1/sandboxes?limit=20'
# 将实际选定的 sandbox ID 填入，查询仍以 Runtime 为事实，可能返回 404。
SANDBOX_ID=sbx_0123456789abcdef0123456789abcdef
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" \
  "http://127.0.0.1:18083/v1/sandboxes/$SANDBOX_ID"
curl -X DELETE -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" \
  "http://127.0.0.1:18083/v1/sandboxes/$SANDBOX_ID"
```

删除仍默认保留 workspace，遵循原身份、版本和清理规则；列表不会代替这些检查。

## 5. 查询 sandbox 状态

### `GET /v1/sandboxes/{sandbox_id}`

在默认 1 秒的 HTTP 整体查询超时内，读取指定 sandbox 当前的 Docker 容器状态、Docker health 状态和生命周期时间。Service 先查询 Runtime 中的实际实例，不存在仍返回 404，即使数据库中有记录；再读取 SQLite，核对实例 ID、内部事务 ID 和创建时间。匹配时采用数据库当前的 `expires_at`，运行状态继续来自 Docker。续期后，HTTP 查询返回新期限，Docker 初始标签保持原值。

新建 Runtime/Service 或重启 Control 后仍可从同一个数据库恢复记录；查询不重新取时、不自动延长过期时间。数据库不可用或身份不匹配时返回稳定错误，不静默回退到可能过时的 Docker 标签。内部事务 ID 仅用于核验，不加入公开响应。

路径参数必须符合以下格式：

```text
sbx_<32 位小写十六进制字符>
```

请求示例：

```bash
SANDBOX_ID=sbx_0123456789abcdef0123456789abcdef
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}"
```

查询成功时返回 HTTP 200：

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
    "status": "ready",
    "reason": "health_check_passed",
    "message": "Agent health check passed",
    "created_at": "2026-10-19T08:00:00Z",
    "expires_at": "2026-10-19T08:30:00Z"
  }
}
```

`status` 是面向调用方的概要状态，`reason` 和 `message` 说明产生该状态的具体事实。

没有数据库记录时，继续返回 Docker 标签中的初始时间，不自动补写记录或接管数据库丢失前的实例。旧实例同时没有两个时间标签时，响应中的 `created_at`、`expires_at` 均为 `null`，控制面不补写标签，也不接管旧实例的 TTL。旧实例状态查询和删除能力保留，但拒绝交付无认证的旧 endpoint，需重建实例。时间标签只缺少一项、格式错误或 `expires_at < created_at` 时，返回 HTTP 500，文案为 `sandbox state could not be determined`，不暴露原始解析异常，也不猜测时间。

`expires_at` 表示计划过期时间。查询本身不触发删除，超过该时间也不会增加 `expired` 状态，`ready` 表示 Agent 健康，启用出口时还要求出口健康及拓扑正确，不保证公网可达。应用启动后默认在后台周期回收，每轮结束后等待 60 秒、每轮最多 100 条；到实际删除前，状态、endpoint 与命令执行保持现有语义。扫描与失败重试可能延迟回收；没有公开回收 API，配置及单进程限制见 [控制面设计](DESIGN.md#后台周期回收)。

启用出口时，`egress_missing`、`egress_stopped`、`egress_unhealthy` 返回 `status: failed`，`egress_starting` 返回 `status: starting`；查询仍为 HTTP 200。策略标签损坏、不一致、归属或拓扑异常返回既有 500 `sandbox state could not be determined`，不把它们当成可正常使用的禁用出口实例。无论新旧策略，查询都检查已发现角色的策略一致性，不因主容器标签缺失忽略其他资源的策略。

### 状态与原因

| Docker 事实                       | `status`   | `reason`                      | `message`                                                   |
| --------------------------------- | ------------ | ------------------------------- | ------------------------------------------------------------- |
| 容器已创建但尚未运行              | `starting` | `container_created`           | `container has been created but is not running`             |
| 容器正在重启                      | `starting` | `container_restarting`        | `container is restarting`                                   |
| 容器运行中，未配置 health check   | `running`  | `health_check_not_configured` | `container is running but no health check is configured`    |
| 容器运行中，health check 正在启动 | `starting` | `health_check_starting`       | `container is running and its health check is starting`     |
| health check 为`healthy`        | `ready`    | `health_check_passed`         | `Agent health check passed`                                 |
| health check 为`unhealthy`      | `failed`   | `health_check_failed`         | `Agent health check is failing`                             |
| 容器已暂停                        | `paused`   | `container_paused`            | `container is paused`                                       |
| 容器以退出码 0 结束               | `stopped`  | `container_exited`            | `container exited successfully`                             |
| 容器以非零退出码结束              | `failed`   | `container_exited_with_error` | `container exited with a non-zero status`                   |
| 容器因超过内存限制被终止          | `failed`   | `container_oom_killed`        | `container was terminated after exceeding its memory limit` |
| Docker 将容器标记为 dead          | `failed`   | `container_dead`              | `Docker reports that the container is dead`                 |

只有 Docker health 明确为 `healthy` 时才返回 `ready`。运行时为所有主容器配置固定 wget 健康检查，访问容器内部的 `http://127.0.0.1:8080/healthz`，覆盖镜像自带的健康检查，health starting 时返回 `starting`，unhealthy 时返回 `failed`。控制面只读取 Docker 状态，创建接口仍返回 `started` 而不等待检查通过。

`ready` 表示容器内部 Agent 健康，不代表宿主机动态入口或外部代理可用。镜像重建不会更新旧容器；没有健康检查的旧容器运行时仍返回 `running / health_check_not_configured`。健康检查失败不会触发容器删除、工作区清理或自动重启。

### 查询错误

| HTTP 状态码 | `message`                                   | 含义                                                                                      |
| ----------- | --------------------------------------------- | ----------------------------------------------------------------------------------------- |
| 400         | `invalid sandbox ID`                        | ID 格式无效                                                                               |
| 404         | `sandbox not found`                         | 无此受管容器，含同名的非受管容器                                                          |
| 503         | `Docker runtime is unavailable`             | Docker daemon 不可用                                                                      |
| 503         | `sandbox lifecycle metadata is unavailable` | 生命周期存储不可用，含 sandbox ID，不回退到标签时间                                       |
| 409         | `sandbox lifecycle metadata conflict`       | 记录与实际实例的 ID、事务 ID 或创建时间不匹配，含 sandbox ID                              |
| 504         | `sandbox state query timed out`             | 查询未在有限时间内完成                                                                    |
| 500         | `sandbox state could not be determined`     | Docker 返回重复、未知或无法可靠解析的受管状态，或时间标签单项缺失、格式错误、时间顺序错误 |

未知 sandbox 的响应不会说明同名非本项目容器是否存在：

```json
{
  "code": 404,
  "message": "sandbox not found",
  "data": null
}
```

### `GET /v1/sandboxes/{sandbox_id}/pending-inspection`

从列表选定 `pending` 实例后，用该接口诊断创建中断留下的资源。启用管理员认证时，请求携带控制面的 Bearer key。

```bash
curl -i -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" \
  "http://127.0.0.1:18083/v1/sandboxes/$SANDBOX_ID/pending-inspection"
```

控制面按 ID 读取生命周期记录，用原事务和已绑定的工作区核验 Docker 资源，随后重读记录。查询只读取 Store 和 Runtime。HTTP 200 返回一次观测，例如只找到内部网络时：

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
    "classification": "partial",
    "reason": "resources_partial",
    "found_resources": ["network"],
    "missing_resources": ["container", "proxy", "ingress", "workspace"]
  }
}
```

| `classification` | `reason`                                                                                                                                      | 此次观测                                         |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `all_present`    | `resources_present`                                                                                                                           | 预期资源齐全且归属匹配                           |
| `partial`        | `resources_partial`                                                                                                                           | 找到部分匹配资源                                 |
| `not_found`      | `resources_not_found`                                                                                                                         | 生命周期记录仍在，未找到匹配的受管资源           |
| `conflict`       | `resource_ownership_conflict`、`workspace_binding_conflict`、`endpoint_auth_configuration_conflict` 或 `network_configuration_conflict` | 归属、工作区绑定、入口配置或网络配置冲突         |
| `changed`        | `pending_record_changed`                                                                                                                      | 核验期间记录内容发生变化或消失，两个资源列表为空 |

列表只包含资源类型，例如 `container`、`proxy`、`network`、`ingress`、`workspace` 和启用受控出口时的 `egress`。归属冲突可能阻止完成清点，此时两个列表均可为空。创建确认和 Agent 就绪继续由现有恢复流程判定。`not_found` 仅描述本次核验结果，记录年龄无法证明创建已经结束。

| HTTP 状态码 | `message`                                                                                    | 含义                                        |
| ----------- | ---------------------------------------------------------------------------------------------- | ------------------------------------------- |
| 400         | `invalid sandbox ID`                                                                         | 路径 ID 格式无效                            |
| 401         | `authentication required`                                                                    | 已启用认证且凭据缺失或无效                  |
| 404         | `sandbox not found`                                                                          | 初次查询没有生命周期记录                    |
| 409         | `sandbox is not pending`                                                                     | 初次读取时记录为 `active` 或 `deleting` |
| 503         | `sandbox lifecycle metadata is unavailable` 或 `sandbox pending inspection is unavailable` | 存储读取失败或无法可靠核验 Docker 资源      |
| 504         | `sandbox pending inspection timed out`                                                       | 达到 `sandbox_query_timeout`              |

超时或取消后，控制面等待已经启动的读取和检查收尾，因此实际返回可能超过查询期限。启动恢复、周期回收和显式删除各自使用原入口。

## 6. 查询本机入口

### `GET /v1/sandboxes/{sandbox_id}/endpoint`

通过 `API → SandboxService → SandboxRuntime/Store` 在默认 1 秒的整体查询超时内核验入口，并交付实例执行凭据。先核验实际资源，再比对生命周期、凭据和代理配置的实例／事务身份及创建时间。控制面重启或更换管理员 key 不重新生成 Token。ID 格式与状态查询相同。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}/endpoint"
```

HTTP 200：

```json
{"code":200,"message":"ok","data":{"sandbox_id":"sbx_0123456789abcdef0123456789abcdef","url":"http://127.0.0.1:49153","auth_required":true,"access_token":"<该实例的43字符随机Token>"}}
```

在 `control_plane/.env` 设置 `AGENT_SANDBOX_INSTANCE_AUTH_ENABLED=false` 并重启控制面后，新建实例返回相同结构，其中 `auth_required` 为 `false`，`access_token` 为 JSON `null`。调用方省略实例认证头。已有实例继续返回其创建时的认证模式。显式匿名入口允许能连接该 loopback 端口的进程访问命令、文件与服务。

地址从代理实际 `NetworkSettings.Ports["8080/tcp"]` 读取，不根据 `HostConfig.PortBindings` 推断已发布；仅接受唯一 `127.0.0.1`、1–65535 端口。查询核验 sandbox/proxy 完整归属、相同事务 ID、专属网络标签与实际连接、sandbox DNS 别名和 proxy running/healthy。`ready` 继续表示内部 Agent 健康，入口可用性由本接口单独判断。

| HTTP 状态码 | `message`                                              | 含义                                                     |
| ----------- | -------------------------------------------------------- | -------------------------------------------------------- |
| 400         | `invalid sandbox ID`                                   | ID 格式无效                                              |
| 404         | `sandbox not found`                                    | 无此受管实例                                             |
| 409         | `legacy endpoint is unauthenticated; recreate sandbox` | `legacy endpoint is unauthenticated; recreate sandbox` |
| 409         | `sandbox lifecycle metadata conflict`                  | 生命周期或凭据身份不匹配                                 |
| 503         | `execution credentials are unavailable`                | `execution credentials are unavailable`                |
| 503         | `sandbox lifecycle metadata is unavailable`            | 生命周期存储不可用                                       |
| 503         | `sandbox endpoint is unavailable`                      | `sandbox endpoint is unavailable`                      |
| 504         | `sandbox endpoint query timed out`                     | `sandbox endpoint query timed out`                     |

入口缺失、代理未就绪、归属或事务不匹配、网络错误、端口未实际发布、多个候选 proxy 或 Docker 不可用均返回稳定 503；HTTP 整体或 Docker transport 超时返回稳定 504。没有 proxy 的旧实例返回 503，不会修改既有实例。错误不暴露 Docker 细节。

本接口响应带 `Cache-Control: no-store`。Token 不在 URL 或普通实例查询中返回；不能记录、输出或向其他实例发送。受保护实例缺少凭据、认证版本未知或代理配置不一致时拒绝交付，不补发、不降级。

调用受保护的实例入口时使用 `Authorization: Bearer <access_token>`，不能使用管理员 key。所有命令、文件、SSE、后台任务及输出路径均由入口校验；只有精确 `GET /healthz` 匿名，路径、方法或 query 变体不放行。无效实例凭据固定 401，文案为 `valid sandbox credential required`，附 `WWW-Authenticate: Bearer`；协议层拒绝的畸形或重复认证头可返回 400，不转发 Agent。认证通过后代理移除专用认证头，Agent 不接收 Token。

客户端根据本次 endpoint 的 `auth_required` 选择认证方式。旧 SDK 只接受受保护入口，访问显式匿名实例时需要升级。旧无认证入口返回 409 并要求删除后重建；升级不改造旧代理，已知旧地址仍可能有效。Token 随入口生命周期有效，不逐请求检查 TTL 或暂停；到期到回收可能有延迟，也不保护容器内部直接访问 Agent。此 URL 仍仅供可信本机使用，控制面不转发数据面调用。

### 查询受控 HTTP 服务入口

#### `GET /v1/sandboxes/{sandbox_id}/services/{port}/endpoint`

遵循控制面管理员认证设置；成功及错误响应均设置 `Cache-Control: no-store`。`port` 是规范十进制整数 1024～65535，排除 Agent 保留的 8080，不接受符号、前导零、空白或小数。非法端口返回 400，固定文案 `invalid service port`，不读取 Store 或调用 Runtime。实例 ID 沿用原入口校验规则。

请求示例（占位符由调用方替换，避免将响应中的凭据写入日志）：

```http
GET /v1/sandboxes/sbx_0123456789abcdef0123456789abcdef/services/3000/endpoint HTTP/1.1
Host: 127.0.0.1:18083
Authorization: Bearer <管理员API key>
```

成功 HTTP 200：

```json
{"code":200,"message":"ok","data":{"sandbox_id":"sbx_0123456789abcdef0123456789abcdef","port":3000,"url":"http://127.0.0.1:49153/services/3000/","auth_required":true,"access_token":"<该实例的43字符随机Token>"}}
```

API → Service 复用原入口的资源归属、网络、实际 loopback 端口、生命周期身份及凭据核验，再核对服务能力版本。URL 固定使用本实例入口和 `/services/<port>/`，包含末尾斜杠，不接受任意上游地址。查询只交付连接信息，不向应用端口发起 HTTP、不启动服务、不检查监听或应用健康，也不添加持久化记录。

| HTTP 状态码 | `message`                                                     | 含义                                                            |
| ----------- | --------------------------------------------------------------- | --------------------------------------------------------------- |
| 400         | `invalid service port`                                        | 端口不在许可范围或格式无效                                      |
| 400         | `invalid sandbox ID`                                          | ID 格式无效                                                     |
| 404         | `sandbox not found`                                           | 已校验的 ID 无对应实例                                          |
| 409         | `proxy does not support service forwarding; recreate sandbox` | `proxy does not support service forwarding; recreate sandbox` |
| 409         | `sandbox lifecycle metadata conflict`                         | 生命周期或凭据身份不匹配                                        |
| 503         | `execution credentials are unavailable`                       | 凭据不可用或无法验证                                            |
| 503         | `sandbox lifecycle metadata is unavailable`                   | 生命周期存储不可用                                              |
| 503         | `sandbox endpoint is unavailable`                             | 入口、拓扑、能力标签不一致或 Docker 不可用                      |
| 504         | `sandbox service endpoint query timed out`                    | `sandbox service endpoint query timed out`                    |

默认整体只读期限仍为 `sandbox_query_timeout=1.0` 秒，涵盖 Runtime 与 Store；传输超时也表达为服务入口查询超时。认证旧代理缺少服务能力时保留原命令、文件入口，新接口返回 409；无认证旧代理同样不交付服务入口。能力标记未知、部分缺失或实际镜像不符时按不可用拒绝，不自动改造、降级或重建实例。

应用需在实例内监听 `0.0.0.0:<port>`。服务连接沿用该实例的 `auth_required` 和 `access_token`。匿名实例省略认证头。受保护实例的调用方只向返回 URL 附加实例 `Authorization: Bearer <access_token>`，禁止发送管理员 key。受保护实例的 `/services/<port>/healthz` 也需要实例认证；只有代理根路径的精确 `GET /healthz` 匿名。token 仍是原实例执行凭据，可访问该实例的 Agent 命令和文件，不是按服务端口划分的权限，不应发给不可信应用用户。

代理将规范原始 URI 的服务前缀移除后发往固定 `sandbox:<port>`，保留后续路径和 query；拒绝端口变体、路径点段、编码分隔符、反斜杠、绝对形式请求和 Upgrade。仅支持普通 HTTP 的 GET、HEAD、POST、PUT、PATCH、DELETE、OPTIONS；认证与平台转发头不会交给应用，X-Accel 控制响应被忽略和隐藏。每实例服务请求最多并发 8 个、请求体 10 MiB、请求头缓冲上限 32 KiB（单个头部字段受 8 KiB 缓冲限制），建连 2 秒、上游读写空闲 30 秒、下行写入空闲 40 秒；这些是传输限制，不是请求总 deadline。无重试，不自动改写重定向、HTML 或 Cookie；网页须自行兼容路径前缀。

本能力不提供 WebSocket、原始 TCP 或长期服务托管。新版 Agent 后台命令可显式设置最长 24 小时的期限，缺省为 5 分钟；同步与 SSE 默认及上限均为 30 秒。后台取消后需等待原有收尾，暂停不重置任务期限，实例续期不延长任务期限；应用仍受 TTL 和删除约束，TTL 到期或暂停不会瞬时撤销 Token。旧镜像不会自动获得长期限能力。使用方法见 [Python SDK 服务示例](../sdk/python.md#访问实例内的-http-服务)，代理故障定位见 [Docker 实现](RUNBOOK.md#受控-http-服务入口)。

## 7. 续期 sandbox

### `POST /v1/sandboxes/{sandbox_id}/renew`

延长尚未到期的受管实例期限。请求体必须为只包含 `ttl_seconds` 的 JSON 对象，值为 1～86400 的整数。非法 JSON、重复或未知字段，以及缺失或非法的 `ttl_seconds` 均返回 400。请求体按实际读取字节计数，最多 4096 字节。超过上限立即停止读取并返回 413。请求通过校验后才调用续期操作。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST \
  -H 'Content-Type: application/json' \
  -d '{"ttl_seconds":1800}' \
  "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}/renew"
```

每次续期只读取一次带时区 UTC 时钟，按以下规则计算并持久化：

```text
new_expires_at = max(current_expires_at, now + ttl_seconds)
```

`ttl_seconds` 表示从本次续期校验时刻起希望至少保留的时长，不是在原期限上累加。目标时间较早时保留原期限，但仍进行事务与版本保护的提交；重复调用不会按调用次数累加 TTL，但校验时刻向后移动可能使期限延后。创建接口的初始 TTL 独立配置，默认仍为 1800 秒。

成功返回 HTTP 200，时间沿用 RFC 3339 UTC 格式：

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
    "expires_at": "2026-10-19T08:45:00Z"
  }
}
```

Service 先通过 Runtime 只读核验实际实例，再核对数据库记录的实例 ID、事务 ID 和创建时间。仅身份匹配、`management_state=active` 且 `current_expires_at > now` 时允许续期；恰好到期也拒绝。`pending`、`deleting`、已到期或没有生命周期记录的旧实例均返回续期冲突，不自动接管或补写。续期不重建容器、不修改 Docker 初始时间标签、不改变入口或运行状态；成功仅说明生命周期元数据已提交，不代表 Agent 就绪。

续期提交核对事务 ID 与预期版本。续期先提交会使旧回收候选的认领失效；回收或手动删除先认领为 `deleting` 后，续期不能重新续活。并发续期发生版本冲突时返回 409，不刷新版本强行覆盖。续期成功不阻止随后发起的显式手动删除；当前仍以单进程、单 worker 为前提。

续期不套用只读查询的整体超时，也不能将取消或超时解释为没有写入。SQLite 写入期间请求取消会等待最终结果并读取异常，已经提交的期限不反向补偿。调用方断开或没有收到响应时，可能已经提交，应通过状态查询确认实际 `expires_at`。

### 续期错误

| HTTP 状态码 | `message`                                                                  | 含义                                                    |
| ----------- | ---------------------------------------------------------------------------- | ------------------------------------------------------- |
| 400         | `request body must contain only ttl_seconds as an integer from 1 to 86400` | 请求体缺失、JSON 语法错误、对象字段或 TTL 值无效        |
| 400         | `invalid sandbox ID`                                                       | ID 格式无效                                             |
| 413         | `renewal request body must not exceed 4096 bytes`                          | 请求体超出字节上限                                      |
| 404         | `sandbox not found`                                                        | 已校验的 ID 无对应受管实例，即使数据库仍有记录          |
| 409         | `sandbox renewal conflict`                                                 | 无记录、状态不允许、已到期或更新版本冲突，含 sandbox ID |
| 409         | `sandbox lifecycle metadata conflict`                                      | 记录与实际实例的身份或创建时间不匹配，含 sandbox ID     |
| 503         | `sandbox lifecycle metadata is unavailable`                                | 生命周期存储不可用，含 sandbox ID                       |
| 503         | `Docker runtime is unavailable`                                            | Docker daemon 不可用                                    |
| 500         | `internal server error`                                                    | 请求体成功解析为非对象 JSON                             |
| 500         | `sandbox state could not be determined`                                    | Runtime 只读身份核验失败，例如时间标签异常              |

错误沿用统一响应结构。生命周期诊断 ID 位于 `data.sandbox_id`。

## 8. 删除 sandbox

### `DELETE /v1/sandboxes/{sandbox_id}`

通过 `API → SandboxService → SandboxRuntime` 回收受管资源。ID 格式与查询相同，格式无效时在访问 Docker 前返回 400。控制面重启后可从 Docker 标签恢复清单，删除仅剩代理、网络或 workspace 的实例。

Service 先读取生命周期记录，有记录时将 `pending` 或 `active` 原子认领为 `deleting` 并递增版本，已处于 `deleting` 的记录允许重试。随后向 Runtime 传入认领记录的预期事务 ID，Runtime 必须在破坏性操作前核对所有存留角色，包括默认保留的 workspace；不能用 `Runtime.get()` 成功代替删除归属核验。没有记录的旧实例继续按现有规则删除。

| 查询参数             | 类型    | 默认值    | 语义                                                                    |
| -------------------- | ------- | --------- | ----------------------------------------------------------------------- |
| `delete_workspace` | boolean | `false` | `true` 时最后删除实例私有卷；引用显式工作区时返回 409，不开始实例删除 |

默认删除 proxy、sandbox、ingress 网络和 internal 网络，保留 workspace 和文件：

```bash
# Use only the SANDBOX_ID recorded from this creation.
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X DELETE "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}"
```

明确需要删除数据时，显式传参；此操作也适用于运行资源已经删除、仅剩保留卷的情况：

```bash
# Permanently delete all data in this sandbox workspace.
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X DELETE "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}?delete_workspace=true"
```

达到请求的目标状态后返回 **HTTP 200，`data` 为 `null`**。格式合法但无目标受管资源、重复删除，以及默认删除时仅剩保留卷，也返回 200。成功删除运行资源后，实例状态与 endpoint 查询返回 404，旧入口不再可用；保留卷本身不构成可查询实例。

Runtime 确认删除目标完成后，Service 按认领记录的事务 ID 和版本删除元数据。默认保留 workspace 时同样移除已结束实例的生命周期记录，残卷继续按 Docker 完整归属标签和显式删卷请求管理。Docker 删除失败时保留 `deleting`；Docker 已完成但元数据清理失败时返回 500，并在 `data.sandbox_id` 中交付诊断 ID，允许对同一 ID 重试。版本冲突不能盲目刷新版本后删除，已进入删除流程的记录不能修改过期时间。

删除前核验所有候选的完整归属标签、有效且跨角色一致的事务 ID，以及角色唯一性；归属有歧义时先拒绝，不任选一个候选。操作只使用清单中的精确容器/网络 ID 或经核验的卷 Name，每次 stop/remove 前重新读取归属。共享资源及标签不匹配的资源不属于目标。

容器使用有限停止等待，必要时重新核验后强制终止本实例容器。网络被其他容器连接或卷仍被使用时会报告失败，不强制断开其他容器或强制删除卷。已经消失的资源视为完成；部分失败不会重建已删除项，可对同一 ID 重试继续回收。

### 删除错误

| HTTP 状态码 | `message`                                   | 含义                                                     |
| ----------- | --------------------------------------------- | -------------------------------------------------------- |
| 400         | `invalid sandbox ID`                        | ID 格式无效                                              |
| 409         | `sandbox resource ownership conflict`       | 候选重复、事务冲突、归属或精确标识变化                   |
| 503         | `Docker runtime is unavailable`             | Docker 后端无法完成资源发现                              |
| 503         | `sandbox lifecycle metadata is unavailable` | 读取或删除认领失败，尚未调用 Runtime，含 sandbox ID      |
| 409         | `sandbox lifecycle metadata conflict`       | 生命周期记录身份冲突，含 sandbox ID                      |
| 500         | `sandbox deletion was incomplete`           | 回收未达到目标状态，含`sandbox_id`                     |
| 500         | `sandbox lifecycle metadata cleanup failed` | Docker 已完成，但元数据清理失败或版本冲突，含 sandbox ID |
| 400         | `invalid request`                           | `delete_workspace` 不是可接受的 boolean                |

部分清理失败的稳定响应示例：

```json
{
  "code": 500,
  "message": "sandbox deletion was incomplete",
  "data": {
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef"
  }
}
```

DELETE 不套用状态/入口查询的 1 秒整体超时；SDK 调用仍有有限 transport timeout。请求取消不等于同步 Docker 或 SQLite 操作停止：Runtime 删除与后续元数据清理作为关键收尾，首次和重复取消均等待最终结果并读取后台异常，再传播取消或可追踪的失败。调用者未收到结果时应对同一 ID 重试，以当前资源事实确认结果。

默认保留卷会持续占用宿主磁盘。周期及显式单轮过期回收同样保留 workspace；尚无后台卷回收任务，需要调用者记录 sandbox ID 并显式决定数据回收时间。该保留策略不改变创建失败时的事务回滚。

## 9. 主动就绪检查

### `GET /v1/sandboxes/{sandbox_id}/readyz`

只读检查本次 Control → 实例入口代理 → Agent 的 HTTP 链路。先复用状态查询的实际实例及生命周期身份核验；状态不是 `ready` 时立即返回未就绪，不查询入口或请求 Agent。随后复用 endpoint 核验，核对返回的实例 ID，最后向该入口的固定 `/healthz` 请求一次，不轮询或重试。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}/readyz"
```

Agent 返回 HTTP 200 且 JSON 为 `{"code":200,"message":"ok","data":{"status":"ok"}}` 时，Control 返回 HTTP 200：

```json
{"code":200,"message":"ok","data":{"sandbox_id":"sbx_0123456789abcdef0123456789abcdef","status":"ready"}}
```

整次检查使用 `sandbox_query_timeout` 的整体 deadline，默认 1 秒，覆盖状态、元数据、入口和 HTTP 探测。HTTP 探针另有默认 0.5 秒的网络及整次探测超时。取消会传播到 HTTP 请求，并等待响应和连接关闭；检查不写入数据库、不续期或改变 Docker 资源。

目标只接受核验后的 `http://127.0.0.1:<1～65535>` 入口（可带根路径 `/`），不接受调用方 URL、任意主机、用户信息、其他路径、query 或 fragment。固定 GET `/healthz`，禁止重定向和环境代理，要求未压缩响应，按原始字节有界读取，最多 4 KiB；错误不包含原始响应或底层异常。

| HTTP 状态码 | `data.reason`                  | 含义                                                                           |
| ----------- | -------------------------------- | ------------------------------------------------------------------------------ |
| 404         | —                               | 已校验的 ID 无对应受管实例                                                     |
| 503         | `sandbox_not_ready`            | 实例状态尚未达到 `ready`                                                     |
| 503         | `sandbox_endpoint_unavailable` | 入口核验失败，或入口返回的实例 ID 不匹配                                       |
| 503         | `sandbox_agent_unavailable`    | 目标地址不允许、连接失败、探针超时、非 200、健康 JSON 无效、响应过大或压缩响应 |
| 504         | `sandbox_readiness_timeout`    | 整次检查未在 API deadline 内完成                                               |
| 503         | `docker_unavailable`           | 初始状态查询时 Docker 不可用                                                   |
| 500         | —                               | 初始运行状态无法可靠确认                                                       |
| 503         | —                               | 生命周期存储不可用，含 sandbox ID                                              |
| 409         | —                               | 元数据与实际实例身份不匹配，含 sandbox ID                                      |

根 `/readyz` 仍只检查 Docker，状态查询中的 `ready` 仍只表示 Docker health 为 healthy；本接口额外确认本次实际入口链路。成功是当下观察，不保证下一条命令成功、剩余执行额度或更强的安全隔离，也不构成跨系统原子快照。没有等待就绪、周期探测或自动续期。

## 10. 暂停与恢复

### `POST /v1/sandboxes/{sandbox_id}/pause`

### `POST /v1/sandboxes/{sandbox_id}/resume`

请求无需 JSON body。成功均返回 **HTTP 200，`data` 为 `null`**；只在 Docker 确认目标状态后返回，不等待恢复后的 Agent health 变为 healthy。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}/pause"
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}"
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}/resume"
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i "http://127.0.0.1:18083/v1/sandboxes/${SANDBOX_ID}/readyz"
```

仅允许实际资源与生命周期记录身份一致、管理状态为 `active` 且尚未到期的实例。无记录旧实例、`pending`、`deleting`、到期或状态不允许时返回对应操作冲突；恰好到期也拒绝。已达到本次目标的重复请求仍执行完整核验，满足准入时返回 200。主容器不存在时返回 404，ID 格式无效时返回 400；存储故障、身份冲突与 Docker 不可用继续使用既有稳定错误。

暂停通过 Docker 冻结原容器内的 Agent 和用户进程，保留进程内存、容器 ID、网络、入口端口、标签及 workspace；恢复在同一进程上继续。非空出口策略下，暂停按 sandbox → egress，恢复按 egress → sandbox，入口 proxy 保持运行。查询公开 `status: paused / reason: container_paused`；主容器与运行中出口的冻结状态不一致时返回 `failed / pause_incomplete`，缺失或异常出口仍使用相应 `egress_*` 原因。实例 `/readyz` 在状态检查阶段返回 503，`data.reason` 为 `sandbox_not_ready`，不访问被冻结的 Agent。endpoint 仍校验既有入口和 proxy health；暂停期间该健康检查可能过期而返回 503，但不更改发布端口或配置，也不代表可执行请求。

TTL 在暂停期间继续计算，未到期的暂停实例仍可续期；手动删除和到期回收可终止暂停实例，默认保留 workspace。SQLite schema 和 `pending/active/deleting` 管理状态不变，暂停事实从 Docker 恢复，控制面重启不会丢失该事实。

冻结不释放内存，不是 checkpoint、容器重建或宿主重启恢复。既有 TCP、SSE、CONNECT 连接可能因客户端、代理或远端期限而断开；Agent 命令 timeout 与终态保留期不保证随暂停冻结，恢复后可能立即超时或清理。调用方应在恢复后重新检查 readyz，并按现有接口查询后台任务结果。

| HTTP 状态码 | `message`                               | 含义                                         |
| ----------- | ----------------------------------------- | -------------------------------------------- |
| 404         | `sandbox not found`                     | 已校验的 ID 无对应受管主容器                 |
| 409         | `sandbox pause conflict`                | 管理状态、期限、运行状态或资源归属不允许操作 |
| 500         | `sandbox pause failed`                  | 操作或结果确认失败                           |
| 503         | `Docker runtime is unavailable`         | Docker 或生命周期存储不可用                  |
| 409         | `sandbox lifecycle metadata conflict`   | 记录与实际实例身份冲突                       |
| 500         | `sandbox state could not be determined` | 前置实际状态无法可靠读取                     |

暂停与恢复使用有限 Docker transport timeout，不套用只读查询的整体超时。请求取消或响应丢失不证明操作未执行；首次及重复取消均等待已开始的关键操作收尾并读取结果，再按状态查询或同一目标重试。多容器操作没有跨 Docker 原子事务；失败后可能保留部分状态，重试依据实际资源继续收敛，不重建容器或修改期限。

## 11. 创建独立工作区

### `POST /v1/workspaces`

创建一个可在多个实例之间顺序复用的工作区。工作区保存挂载在 `/workspace` 下的文件，同一时刻只能由一个实例占用。进程、连接、后台命令、工作区以外的系统状态以及环境、CPU、内存、TTL 和网络配置均属于实例。

请求体可留空，也可提交 `{}` 或仅含 `environment` 的 JSON 对象。默认环境为 `basic`。控制面从已注册的环境解析并固定本地镜像 ID，镜像须预先准备。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X POST \
  -H 'Content-Type: application/json' \
  -d '{"environment":"basic"}' \
  "http://127.0.0.1:18083/v1/workspaces"
```

成功返回 HTTP 200。请将实际响应的 `data.workspace_id` 保存为 `WORKSPACE_ID`，后续查询、绑定和删除均使用这个值。

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "workspace_id": "wsp_0123456789abcdef0123456789abcdef",
    "status": "available",
    "sandbox_id": null,
    "created_at": "2026-11-03T08:00:00Z"
  }
}
```

### 创建工作区错误

| HTTP 状态码 | `message` | 含义 |
| --- | --- | --- |
| 400 | `invalid workspace creation options` | JSON 语法错误、字段重复或未知、数值不符合 JSON 标准，或环境名无效（包括 `null` 和未注册的环境）。镜像、宿主路径、卷名及权限均为未知字段 |
| 413 | `creation request body must not exceed 4096 bytes` | 实际读取的请求体超过 4096 字节 |
| 409 | `workspace conflict` | 创建记录或确认版本时发生冲突 |
| 500 | `internal server error` | JSON 顶层值为数组、字符串、数字、布尔值或 `null` |
| 500 | `workspace operation failed` | 创建工作区卷或初始化失败 |
| 503 | `workspace is unavailable` | 工作区元数据无法写入或确认 |

Docker 和镜像预检错误沿用实例创建的错误映射。创建取消或结果不明时可能留下 `pending` 记录及卷。错误响应若含 `data.workspace_id`，请保留该 ID 用于诊断。当前没有自动接管或修复 pending 工作区的接口。

## 12. 列出全部独立工作区

### `GET /v1/workspaces`

分页列出当前控制面数据库登记的独立工作区，包括空闲、占用中、创建中和删除中的记录。首页可直接调用。控制面开启管理员认证时传入管理员 Bearer key，关闭时可省略认证头。

```bash
curl -sS --noproxy 127.0.0.1 \
  -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" \
  'http://127.0.0.1:18083/v1/workspaces?limit=20'
```

成功返回 HTTP 200。下面的示例中只有一个已被实例占用的工作区。

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "items": [
      {
        "workspace_id": "wsp_0123456789abcdef0123456789abcdef",
        "status": "occupied",
        "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
        "created_at": "2026-11-03T08:00:00Z"
      }
    ],
    "next_cursor": null
  }
}
```

`limit` 默认为 20，允许 1～100。每页按创建时间升序排列，同一时刻创建的工作区按 ID 升序排列。当 `data.next_cursor` 有值时，把它原样保存为 `CURSOR` 并请求下一页，直到返回 `null`。空库返回 `items: []` 和 `next_cursor: null`。每次翻页读取当时的数据库，并发创建或删除可能影响后续页。

```bash
curl -sS --noproxy 127.0.0.1 -G \
  -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" \
  --data-urlencode 'limit=20' --data-urlencode "cursor=$CURSOR" \
  'http://127.0.0.1:18083/v1/workspaces'
```

`status` 和 `sandbox_id` 表示数据库记录的状态与占用关系。Docker 离线时，只要数据库可读仍可列出工作区。要核验实际卷的归属及引用，请按 ID 查询详情。实例默认创建的私有卷没有独立工作区记录。

| HTTP 状态码 | `message` | 含义 |
| --- | --- | --- |
| 400 | `invalid workspace list parameters` | 未知或重复参数、非法页大小或无效游标 |
| 401 | `authentication required` | 控制面开启认证，管理员凭据缺失或无效 |
| 503 | `workspace list is unavailable` | 工作区记录无法读取 |
| 504 | `workspace list query timed out` | 查询超出控制面的只读期限 |

## 13. 查询独立工作区

### `GET /v1/workspaces/{workspace_id}`

按 ID 查询工作区的状态、占用实例和创建时间。`workspace_id` 格式为 `wsp_` 加 32 位小写十六进制字符。如需查找工作区 ID，请先[列出全部独立工作区](#12-列出全部独立工作区)。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i \
  "http://127.0.0.1:18083/v1/workspaces/${WORKSPACE_ID}"
```

成功返回 HTTP 200。以下示例中，`sandbox_id` 是当前占用工作区的实例 ID。

```json
{
  "code": 200,
  "message": "ok",
  "data": {
    "workspace_id": "wsp_0123456789abcdef0123456789abcdef",
    "status": "occupied",
    "sandbox_id": "sbx_0123456789abcdef0123456789abcdef",
    "created_at": "2026-11-03T08:00:00Z"
  }
}
```

| `status` | 含义 |
| --- | --- |
| `pending` | 已写入创建记录，尚未确认创建完成 |
| `available` | 工作区空闲，可供镜像 ID 匹配的实例绑定 |
| `occupied` | 工作区已被 `sandbox_id` 对应的实例占用 |
| `deleting` | 已进入删除流程 |

工作区未被占用时，`sandbox_id` 为 `null`。查询会核验持久化记录、实际卷的归属与驱动，以及容器对卷的引用。整个只读操作沿用 `sandbox_query_timeout`，响应仅包含上述四个业务字段。

### 查询工作区错误

| HTTP 状态码 | `message` | 含义 |
| --- | --- | --- |
| 400 | `invalid workspace ID` | 路径中的 ID 格式无效 |
| 404 | `workspace not found` | 工作区无记录，或按精确卷名核验后确认卷已丢失 |
| 409 | `workspace conflict` | 记录版本、实际卷归属或引用存在冲突 |
| 503 | `workspace is unavailable` | 无法可靠读取工作区记录或核验实际卷 |
| 504 | `workspace query timed out` | 查询超出整体期限 |

## 14. 删除独立工作区

### `DELETE /v1/workspaces/{workspace_id}`

永久删除空闲工作区及其中的文件。如果工作区仍被实例占用，先[删除该实例](#8-删除-sandbox)释放占用，再用同一工作区 ID 调用本接口。对绑定了独立工作区的实例使用 `?delete_workspace=true` 会返回 HTTP 409 和 `workspace must be deleted separately`。

```bash
curl -H "Authorization: Bearer $AGENT_SANDBOX_API_KEY" -i -X DELETE \
  "http://127.0.0.1:18083/v1/workspaces/${WORKSPACE_ID}"
```

控制面确认卷已消失后才删除元数据。成功返回 HTTP 200，对同一合法 ID 重复删除也返回相同响应。

```json
{"code":200,"message":"ok","data":null}
```

### 删除工作区错误

| HTTP 状态码 | `message` | 含义 |
| --- | --- | --- |
| 400 | `invalid workspace ID` | 路径中的 ID 格式无效 |
| 409 | `workspace conflict` | 工作区仍被占用、仍为 `pending`，或身份、版本及容器引用存在冲突 |
| 500 | `workspace operation failed` | 删除卷或确认卷已消失时失败 |
| 503 | `workspace is unavailable` | 无法可靠核验工作区或更新元数据 |

创建和删除均不套用只读查询的整体超时。请求取消时控制面会等待已开始的关键操作收尾。如果删除响应丢失，可用原工作区 ID 重试，包括已经进入 `deleting` 的工作区。当前没有自动工作区回收、克隆或导入接口，历史私有卷也不会自动成为独立工作区。

## 15. HTTP 方法

通过认证后，使用当前路径未注册的方法时返回 HTTP 405 和统一 JSON。`Allow` 列出该路径所有已注册的方法，去重并按字母排序。例如 `/v1/sandboxes` 的 `Allow` 为 `GET, POST`。

## 16. 当前限制

- 单管理员 key 与新动态实例 Token 分工不同；没有多租户授权、动态轮换或审计。旧入口未改造，容器内 Agent 未做权限分离，只能用于可信本机开发。
- 创建允许 basic/python/node 环境及受约束的 CPU、内存和初始 TTL，缺省 basic、1800 秒；支持显式续期及周期或内部单轮回收，没有自动续期客户端或公开回收接口。
- 预制环境基于 Alpine，不承诺任意 glibc 二进制、第三方依赖或完整开发工具链可用；任意镜像、动态 Agent 注入及其他发行版仍属后续方向。
- 创建并发、同库实例总量与资源预算分别限制。运行中的实例沿用原创建成本。
- Docker 标签保存初始生命周期信息，SQLite 保存可更新的生命周期记录；当前不通过 `container.update` 修改标签，不隐式同步或接管无记录旧实例。
- SQLite 与 Docker 没有跨系统原子事务或自动故障恢复；数据库记录不证明实例存在，未确认创建的 `pending` 仍需核验或手动删除。续期与删除认领通过版本和状态保护，不提供跨进程互斥或 exactly-once 保证。
- 入口支持本机 Agent HTTP 与实例内受约束端口的普通 HTTP 服务；服务端口限 1024～65535 且排除 8080，不支持任意上游地址、WebSocket、原始 TCP 或长期托管，也不保证网页前缀兼容。
- 状态查询合并 Docker 事实与身份匹配的数据库时间，不会主动启动、停止、修复、补写或清理 sandbox。
- Control 不直接访问容器 IP；状态查询根据 Docker health 报告 `ready`，实例级 `/readyz` 通过核验后的本机入口主动检查 Agent。
- 创建响应中的 `started` 与查询响应中的 `ready` 含义不同。
- Control API 不提供 Agent 的命令执行和文件传输能力。
