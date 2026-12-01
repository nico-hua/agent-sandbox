# Ingress Proxy 设计

每个由控制面创建的动态 sandbox 都有一个独立的 Nginx 入口。客户端先向控制面查询实例的本机 URL 和认证方式，再直接向这个 URL 发送命令、文件或应用 HTTP 请求。入口归属、端口和凭据由控制面核验，实际请求由代理转发。[入口查询 API](../control_plane/API.md#6-查询本机入口)

## 请求路径

```mermaid
flowchart LR
    C[本机客户端] -->|查询实例入口| CP[控制面]
    C -->|127.0.0.1 动态端口| P[实例入口 Nginx]
    P -->|sandbox:8080| A[Go Agent]
    P -->|sandbox 的指定端口| S[实例内 HTTP 应用]
```

Docker 为代理的 `8080/tcp` 分配宿主机 loopback 端口。代理同时连接实例的入口网络和内部网络，通过内部网络的固定别名 `sandbox` 访问工作负载。客户端可以选择允许的应用端口，上游主机始终由代理指定。反方向的 HTTP/CONNECT 出站流量由独立的 Egress Proxy 管理。[Docker 创建实现](../../control_plane/runtime/docker/creation.py) · [Egress Proxy 设计](../egress_proxy/DESIGN.md)

## 认证与信任边界

| 创建时的策略 | 控制面交付 | 入口行为 |
| --- | --- | --- |
| 默认开启实例认证 | `auth_required: true` 和该实例的 Token | 客户端发送实例 Bearer Token。仅精确的 `GET /healthz` 可匿名访问 |
| 显式关闭实例认证 | `auth_required: false` 和 `access_token: null` | 可连接该本机端口的进程均可访问命令、文件及应用服务 |

`AGENT_SANDBOX_INSTANCE_AUTH_ENABLED` 由控制面在启动时读取。创建实例时，控制面记录原事务并为其代理选择模式。修改配置并重启控制面只影响后续创建的实例。查询既有实例时，控制面核对实际资源、代理镜像能力、启动配置和原事务的凭据。受保护实例缺失凭据时会拒绝交付入口。[入口核验](../../control_plane/services/endpoint_access.py) · [配置说明](../control_plane/RUNBOOK.md#配置新实例的入口认证)

管理员 key 用于控制面。实例 Token 授权同一实例的 Agent 操作及受控服务访问，把它交给应用调用者也会授予该调用者执行命令和读写文件的能力。代理在转发前移除认证头。部署范围为可信 Linux/WSL 本机，宿主机和 Docker 管理员属于信任边界内。[Agent 协议](../sandbox_agent/API.md)

入口镜像的构建、启动和路由见[实现说明](IMPLEMENTATION.md)。
