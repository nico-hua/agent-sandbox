# Ingress Proxy 实现

## 镜像构建

在仓库根目录执行以下命令。构建上下文为 `ingress_proxy/`。

```bash
docker build -t agent-sandbox-proxy:dev ./ingress_proxy
```

| 文件 | 职责 |
| --- | --- |
| [Dockerfile](../../ingress_proxy/Dockerfile) | 基于 `nginx:alpine` 声明镜像能力，复制模板和启动脚本，以 `nginx` 用户启动并探测 `GET /healthz` |
| [proxy-entrypoint.sh](../../ingress_proxy/proxy-entrypoint.sh) | 校验实例认证配置，生成私有 Nginx 配置并启动进程 |
| [proxy.conf.template](../../ingress_proxy/proxy.conf.template) | 定义入口认证、路径校验、上游、并发限制和网关错误响应 |

创建实例前，Docker Runtime 检查本地镜像的 `io.agent-sandbox.proxy-auth-version=1` 和 `io.agent-sandbox.proxy-services-version=1`。显式匿名模式还要求 `io.agent-sandbox.proxy-auth-disabled-version=1`。检查通过后按实际镜像 ID 创建容器。切换已支持的认证模式可以复用同一镜像；修改模板或启动脚本后，新实例需要使用重新构建的镜像。[镜像预检与容器创建](../../control_plane/runtime/docker/creation.py)

## 容器启动

1. 启动脚本读取 `SANDBOX_PROXY_AUTH_VERSION`。值为 `1` 时校验 `SANDBOX_ACCESS_TOKEN` 是 43 个 URL 安全字符，并生成匹配 Bearer 头的规则。值为 `disabled-v1` 时要求 Token 环境变量未设置，生成允许匿名访问的规则。未知模式或矛盾配置会使脚本退出。
2. 脚本在 `/tmp` 创建权限为 `0700` 的目录。它只替换模板中的 `PROXY_AUTH_RULES`，保留 Nginx 在请求时使用的变量，将生成的配置权限设为 `0600`。
3. 清除渲染变量后先执行 `nginx -t`，通过后再启动前台 Nginx。校验失败只输出固定错误信息，避免配置中的 Token 出现在诊断日志中。[启动脚本](../../ingress_proxy/proxy-entrypoint.sh)

## 路由与错误处理

| 请求 | 上游与传输行为 |
| --- | --- |
| Agent 命令、后台任务与健康检查 | 保留请求路径，转发到 `sandbox:8080` |
| `/v1/commands:stream` | 转发给 Agent，关闭响应缓冲，使客户端能逐段读取 SSE |
| `/v1/files` | 转发给 Agent，关闭请求和响应缓冲，每实例最多同时处理 2 个文件请求 |
| `/services/<port>/…` | 去掉服务前缀，保留后续路径及查询串，转发到 `sandbox:<port>`。允许 1024～65535，排除 Agent 的 8080；每实例最多同时处理 8 个服务请求，请求体上限 10 MiB |

代理先执行实例认证，再校验请求目标。受保护入口缺少有效 Token 时直接返回 401 和 `WWW-Authenticate: Bearer`。服务路径拒绝歧义路径和协议升级，转发时移除认证及平台转发头，并限制上游对 Nginx 内部重定向和缓冲策略的控制。网关生成的错误使用项目 JSON 响应格式，例如并发已满返回 429，上游连接失败返回 503，上游超时返回 504。上游返回的 HTTP 错误保留其响应。[Nginx 模板](../../ingress_proxy/proxy.conf.template) · [服务入口协议](../control_plane/API.md#查询受控-http-服务入口)

## 验证

从 `control_plane/` 运行以下离线测试。渲染测试执行实际启动脚本并检查生成的配置、权限和失败行为，Runtime 测试使用 Docker 替身检查镜像能力、认证标记和凭据的一致性。

```bash
uv run --locked pytest -q tests/runtime/test_proxy_upstream.py tests/runtime/test_endpoint_auth_runtime.py
```

真实 Nginx 的认证、请求头清除和应用转发由显式启用的 Docker 集成测试覆盖。镜像准备和运行条件见[控制面运行手册](../control_plane/RUNBOOK.md)，对应测试见[实例认证](../../control_plane/tests/integration/test_endpoint_auth_integration.py)和[服务转发](../../control_plane/tests/integration/test_service_endpoint_integration.py)。
