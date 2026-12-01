# Agent Sandbox

面向 AI Agent 工作负载的 sandbox 实验项目。宿主侧 Python 控制面通过 Docker 管理实例，容器内的 Go Agent 提供命令执行、文件传输及实时输出。

项目处于早期开发阶段，当前面向 Linux/WSL 本机开发，尚不具备运行不可信代码的生产安全保障。

## 当前功能

- **控制面认证**：可通过 `.env` 启用单管理员 Bearer API key，默认关闭。动态实例默认使用独立 Access Token，可在创建前通过单独的开关关闭。
- **实例管理**：创建、分页列表、查询、续期、暂停、恢复、删除和到期回收，支持控制面重启后查询已有实例及入口。
- **命令执行**：同步 HTTP、前台 SSE 与后台任务，支持工作目录、环境变量、标准输入、超时、并发和输出限制。
- **文件传输**：workspace 内上传和下载，单次上限 10 MiB，拒绝覆盖和路径越界。
- **生命周期管理**：默认 1800 秒 TTL、显式续期、SQLite 持久化和后台周期过期回收，查询返回当前过期时间。
- **Python SDK**：独立同步客户端，封装实例生命周期、命令、文件与显式工作区顺序复用，见 [SDK 使用说明](docs/sdk/python.md)。
- **容器约束**：非 root、只读根文件系统、CPU/内存/进程数限制，以及独立网络和工作区。

控制面支持 basic、python、node 和可信服务端注册的自定义环境。动态实例默认只接内部网络，需要时可选精确域名白名单出口。独立工作区支持同镜像实例之间顺序复用，受控应用入口沿用实例的认证设置。

控制面启动后自动回收到期实例，默认每轮结束后等待 60 秒，每轮最多处理 100 条，保留 workspace。回收可能因扫描间隔、处理耗时或失败重试而延迟；没有公开回收 API。

## 快速开始

运行需要 Linux/WSL、Docker、Python 3.12、[uv](https://docs.astral.sh/uv/) 和 curl。Docker daemon 需已启动，当前用户需有访问权限；开发 Go Agent 另需 Go 1.25。

### 1. 构建镜像

在仓库根目录执行，控制面不会自动构建或拉取镜像：

```bash
docker build -t agent-sandbox-basic:dev ./sandbox_agent
docker build -t agent-sandbox-proxy:dev ./ingress_proxy
```

默认环境为 basic；Python、Node 预制镜像的构建命令见[镜像说明](docs/control_plane/RUNBOOK.md#preset-images)，创建时通过 `environment` 选择。

### 2. 启动控制面

进入 `control_plane/` 安装依赖，并从模板准备本地配置。

```bash
cd control_plane
uv sync --locked
test -f .env || cp .env.example .env
```

模板说明了每项 `.env` 配置的格式和默认值。管理员认证默认关闭。需要启用时，在 `.env` 同时设置 `AGENT_SANDBOX_AUTH_ENABLED=true` 和 `AGENT_SANDBOX_API_KEY`，再启动服务。

实例入口认证由 `AGENT_SANDBOX_INSTANCE_AUTH_ENABLED` 单独控制，默认 `true`。需要匿名访问时，先按上节构建新版代理镜像，在 `control_plane/.env` 设置为 `false`，重启控制面并创建新实例。原实例沿用创建时的认证方式。匿名入口允许能连接该本机端口的进程执行命令、访问文件和应用服务。

```bash
uv run --locked uvicorn control_plane.app:app --app-dir .. --host 127.0.0.1 --port 18083
```

控制面从 `control_plane/.env` 读取启动配置。启用认证时，调用控制面的终端需要设置同一个 `AGENT_SANDBOX_API_KEY`。`.env` 已被 Git 忽略。详见 [认证与启动](docs/control_plane/DESIGN.md#控制面认证与启动配置)。

默认数据库为 `control_plane/.local/lifecycle.sqlite3`，路径不随工作目录变化。启动持 RunLock 初始化或核验 schema 9，版本不匹配时拒绝启动。可在同一数据库内按 CPU、内存、PID 和容器数独立配置创建预算。可选的[固定容量预热池](docs/control_plane/RUNBOOK.md#固定容量预热池)可让默认规格请求直接领取已就绪实例。可选的[自适应容量和前台排队](docs/control_plane/RUNBOOK.md#自适应预热容量与前台队列)支持按需求扩缩容及限时等待。数据库要求详见 [数据库初始化](docs/control_plane/RUNBOOK.md#数据库初始化)。

### 3. 创建并使用 sandbox

在另一个终端执行以下命令。创建接口支持空请求或受约束的 CPU、内存和初始 TTL，详见[创建 API](docs/control_plane/API.md#4-创建-sandbox)；不接受其他 Docker 参数。

```bash
CONTROL_URL=http://127.0.0.1:18083
CURL_AUTH=()
if [[ -n "${AGENT_SANDBOX_API_KEY:-}" ]]; then
  CURL_AUTH=(-H "Authorization: Bearer $AGENT_SANDBOX_API_KEY")
fi
curl "${CURL_AUTH[@]}" -fsS "$CONTROL_URL/readyz"

SANDBOX_ID=$(curl "${CURL_AUTH[@]}" -fsS -X POST "$CONTROL_URL/v1/sandboxes" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["sandbox_id"])')
echo "$SANDBOX_ID"
curl "${CURL_AUTH[@]}" -fsS "$CONTROL_URL/v1/sandboxes/$SANDBOX_ID"
```

JSON 成功响应统一为 HTTP 200，`code` 为 200、`message` 为 `ok`。创建结果的 `status`、`created_at`、`expires_at` 在 `data` 内。`ready` 表示内部 Agent 健康，入口需单独查询；下面以默认开启实例认证为例，入口尚未就绪时会有限重试：

```bash
CONNECTION=$(curl "${CURL_AUTH[@]}" -fsS --retry 10 --retry-delay 1 \
  "$CONTROL_URL/v1/sandboxes/$SANDBOX_ID/endpoint")
ENDPOINT=$(printf '%s' "$CONNECTION" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["url"])')
ACCESS_TOKEN=$(printf '%s' "$CONNECTION" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["access_token"])')
unset CONNECTION

curl -fsS -H "Authorization: Bearer $ACCESS_TOKEN" -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"]}' "$ENDPOINT/v1/commands:run"
```

命令和文件请求发送到 `ENDPOINT`。按上例调用受保护入口时携带实例 Token。匿名实例的 endpoint 返回 `auth_required: false` 和 `access_token: null`，跳过 Token 提取并省略 `Authorization` 请求头。管理员 key 仅用于控制面；不要输出或提交 Token。命令结果从 `data.stdout`、`data.stderr` 和 `data.exit_code` 读取；更多用法见 [Sandbox Agent API 与 curl 示例](docs/sandbox_agent/API.md)。

尚未到期的受管实例可显式续期：

```bash
curl "${CURL_AUTH[@]}" -fsS -H 'Content-Type: application/json' \
  -d '{"ttl_seconds":1800}' "$CONTROL_URL/v1/sandboxes/$SANDBOX_ID/renew"
```

`ttl_seconds` 必须为 1～86400 的整数，表示从本次校验时刻起至少保留的秒数；不会在原期限上累加，也不会缩短期限。已到期或进入删除流程时拒绝续期；取消请求后可能已提交，应查询确认结果。

### 4. 删除 sandbox

默认删除运行资源并保留 workspace，成功返回 HTTP 200，正文为 `{"code":200,"message":"ok","data":null}`。

```bash
curl "${CURL_AUTH[@]}" -i -X DELETE "$CONTROL_URL/v1/sandboxes/$SANDBOX_ID"
```

确认不再需要文件后，对同一个 ID 显式删卷；该操作不可恢复：

```bash
curl "${CURL_AUTH[@]}" -i -X DELETE "$CONTROL_URL/v1/sandboxes/$SANDBOX_ID?delete_workspace=true"
```

保留的 workspace 不会自动回收，请保存 sandbox ID 以便后续删除。

### 5. 独立工作区复用

先创建独立工作区，保存返回的 `workspace_id`。已有工作区的 ID 和占用状态可以从[工作区列表](docs/control_plane/API.md#12-列出全部独立工作区)查询。创建 A 时传入该 ID，获取 A 的入口和 Token 后，以相对路径上传文件。默认删除 A 会释放占用。用同一 `workspace_id` 和相同环境镜像创建 B，再通过 B 的入口及 Token 读取原文件。删除 B 后即可独立删除工作区。详情见 [工作区 API](docs/control_plane/API.md#11-创建独立工作区) 和 [Python 复用示例](examples/python-workspace-reuse.py)。

## 项目结构

```text
control_plane/   Python/FastAPI 控制面与 SQLite 生命周期存储
sandbox_agent/   Go 命令、文件和 SSE 服务
ingress_proxy/   Nginx 动态实例入口代理
egress_proxy/    Go HTTP/CONNECT 出口代理
sdk/python/      独立同步 Python SDK 与 HTTP 边界测试
docs/            API、设计、使用示例和开发进度
```

## 开发与测试

在 `control_plane/` 执行：

```bash
uv sync --locked
uv run --locked pytest -q
uv run --locked python -m compileall -q app.py config api domain services runtime storage common tests
uv tree
```

分别在 `sandbox_agent/` 和 `egress_proxy/` 执行：

```bash
go test ./...
go test -race ./...
go vet ./...
```

默认测试不修改 Docker 资源。需要真实 Docker 验证时，在 `control_plane/` 显式执行：

```bash
RUN_DOCKER_INTEGRATION=1 uv run --locked pytest -q -m docker_integration tests/integration
```

集成测试会创建临时实例，只清理本次创建且归属核验通过的资源。公网用例还需显式设置 `RUN_EGRESS_PUBLIC_INTEGRATION=1`。在 `sdk/python/` 执行 `uv sync --locked` 和 `uv run --locked pytest -q`。在仓库根目录执行 `python3 -m unittest discover -s egress_proxy/tests -p test_smoke_egress.py` 和 `git diff --check`。更多隔离验收步骤见 [运行手册](docs/control_plane/RUNBOOK.md)。

裸 HTTP 客户端和已有实例的响应升级步骤见 [响应协议迁移](docs/control_plane/RUNBOOK.md#切换-http-响应协议)。

## 使用限制

- 控制面使用单管理员 key，动态执行入口默认使用独立 Token；没有多租户授权。旧实例的已知入口地址仍可能可用。所有服务仍只限可信本机，入口认证不代表容器内 Agent 隔离或完整安全隔离。
- Docker socket 仅供宿主侧控制面访问，不得将其或宿主凭证挂载进 sandbox。
- 容器限制尚未构成经过完整验证的安全隔离，workspace 也没有磁盘配额。
- Docker 与 SQLite 的部分失败仍可能需要重试或人工核验；SDK 暂不封装 SSE 和后台命令。
- 同库受管实例默认最多 10 条记录（`max_instances`），创建并发默认 2。四项同库资源预算按需启用，保留卷的磁盘空间另行管理。
- 周期回收以单进程、单 worker 为前提，没有多 worker 协调；未确认创建的记录和无记录旧资源不自动接管。

## 文档

- [文档目录与阅读导航](docs/README.md)
- [Sandbox Agent 设计](docs/sandbox_agent/DESIGN.md)、[API 与 curl 示例](docs/sandbox_agent/API.md)
- [控制面启动与设计](docs/control_plane/DESIGN.md)
- [控制面 API](docs/control_plane/API.md)
- [Python SDK](docs/sdk/python.md)、[工作区复用脚本](examples/python-workspace-reuse.py)
- [运行手册与 Docker 验收](docs/control_plane/RUNBOOK.md)
- [目录与职责](docs/REPOSITORY_LAYOUT.md)
- [开发进度与后续计划](docs/PROJECT_PROGRESS.md)
- [贡献与协作约定](AGENTS.md)

## 许可证

项目尚未选择许可证，当前没有 `LICENSE` 文件。
