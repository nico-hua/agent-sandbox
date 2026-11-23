# Sandbox Agent 设计

本文描述当前 [Go module](../../sandbox_agent/go.mod) 中已经实现的容器内数据面。HTTP 契约和可执行示例见 [API](API.md)；实例创建、状态、入口、续期和删除属于 [控制面 API](../control_plane/API.md)。本文不引入新的接口或隔离方案。

## 职责与边界

SandboxAgent 提供健康检查、同步命令、前台 SSE 命令流、可查询和取消的后台命令，以及 `/workspace` 内的单文件上传和下载。后台任务仅保存在内存，不提供持久化、重启恢复、交互式终端、sandbox 生命周期存储或 Docker 操作。

Agent 与用户进程在同一个容器、同一个用户下运行。命令可以访问该用户有权访问的容器路径；文件 API 的 workspace 限制不会约束命令。容器和网络资源由部署配置或控制面创建，Agent 自身不设置 CPU、内存、PID、网络和磁盘配额。

```mermaid
flowchart LR
    client[本机客户端]
    cp[宿主侧 Python 控制面]
    docker[Docker 资源管理]
    proxy[入口代理]
    subgraph container[Sandbox 容器]
        http[Go HTTP server]
        sync[同步命令 handler]
        stream[SSE handler]
        tasks[后台任务管理器]
        limiter[共享命令并发额度]
        runner[command.Run]
        process[用户进程与原进程组]
        files[文件 handler / os.Root]
        workspace["/workspace"]
        health[healthz]
        http --> sync
        http --> stream
        http --> tasks
        http --> files
        http --> health
        sync --> limiter
        stream --> limiter
        tasks --> limiter
        limiter --> runner
        runner --> process
        files --> workspace
        process --> workspace
    end
    client -->|生命周期 HTTP| cp
    cp --> docker
    client -->|命令、文件、SSE HTTP| proxy
    proxy --> http
```

代理与控制面都不是 Agent 的内部模块。固定 Compose 实例通过 `127.0.0.1:18081` 访问；动态实例应先向控制面查询 endpoint，再把命令和文件请求发到该 URL。两种入口后的 Agent 协议相同。

## 模块与启动

| 源文件                                                                    | 职责                                                         |
| ------------------------------------------------------------------------- | ------------------------------------------------------------ |
| [main.go](../../sandbox_agent/main.go)                                     | 解析参数，装配 handler，监听 TCP，接收退出信号               |
| [server/handler.go](../../sandbox_agent/server/handler.go)                 | 注册路由，装配 Agent 级任务生命周期和共享额度                |
| [server/command_handler.go](../../sandbox_agent/server/command_handler.go) | 校验命令请求、应用 HTTP 默认值、同步收集输出、映射错误       |
| [server/command_limiter.go](../../sandbox_agent/server/command_limiter.go) | 非阻塞命令并发控制                                           |
| [server/command_stream.go](../../sandbox_agent/server/command_stream.go)   | 输出背压、SSE 编码和 flush、终止及取消收尾                   |
| [server/command_tasks.go](../../sandbox_agent/server/command_tasks.go)     | 后台登记、状态快照、有界输出、取消、保留与关闭等待           |
| [server/command_output.go](../../sandbox_agent/server/command_output.go)   | 有界原始字节存储、一致范围读取和兼容结果按需编码             |
| [server/command_tasks_handler.go](../../sandbox_agent/server/command_tasks_handler.go) | 后台提交、查询及取消的 HTTP 编解码                  |
| [command/runner.go](../../sandbox_agent/command/runner.go)                 | 直接执行 argv，连接标准流，应用 cwd、env、timeout 和输出上限 |
| [command/process_linux.go](../../sandbox_agent/command/process_linux.go)   | 创建 Linux 进程组，取消时向原进程组发送 SIGKILL              |
| [command/output_limit.go](../../sandbox_agent/command/output_limit.go)     | 每流计数、截断越界块并触发一次取消                           |
| [server/file_handler.go](../../sandbox_agent/server/file_handler.go)       | workspace 根约束、文件请求额度、上传发布和下载               |
| [server/server.go](../../sandbox_agent/server/server.go)                   | HTTP 超时、服务与后台任务的关闭等待                          |

命令包接受 `context.Context`、`command.Request` 和显式的 stdin/stdout/stderr，不依赖 HTTP。HTTP 层通过 `CommandRunner` 函数注入真实 runner 或测试替身。

`-listen` 默认 `127.0.0.1:8080`；`-max-concurrent-commands` 默认 4，允许 1～1024，非法值使启动失败。镜像的 ENTRYPOINT 将监听地址设为 `0.0.0.0:8080`，由容器网络和本机入口约束可达范围。[Dockerfile](../../sandbox_agent/Dockerfile) 使用 Go 1.25 编译同一 Linux 静态 Agent；最终运行阶段通过维护者构建参数 `RUNTIME_BASE_IMAGE` 选择，默认 basic 为 Alpine 3.22，也可构建基于 Alpine 3.23 的 Python、Node 预制镜像。三者统一使用非 root `sandbox`、`/workspace`、同一健康检查，并覆盖基础镜像的 ENTRYPOINT/CMD；命令与文件协议不因环境变化。版本、构建命令及 Alpine 兼容边界见[预制镜像说明](../control_plane/RUNBOOK.md#preset-images)。

## 命令执行数据流

1. HTTP handler 先检查 POST，最多解码 1 MiB 的单个 JSON 请求，拒绝未知字段和多份 JSON 值。
2. 校验 argv、环境变量名和值、timeout 和输出上限，再尝试获取共享命令额度。额度已满立即返回 429，不排队。
3. runner 以 `exec.CommandContext(argv[0], argv[1:]...)` 启动程序。它不会拼接命令行、拆分参数、展开变量、通配符或隐式添加 shell；需要 shell 时客户端必须显式提供 `["sh", "-c", ...]`。
4. 非空 cwd 设置子进程工作目录，空 cwd 继承 Agent 工作目录；容器配置下通常是 `/workspace`。相对文件路径按子进程 cwd 解析。
5. env 在继承环境上按大小写敏感的变量名覆盖或添加，仅影响该次命令，不修改 Agent 环境。stdin 是请求中解码后的字符串，读完即 EOF。
6. 同步 handler 分别收集 stdout/stderr；SSE handler 将输出块送往流写入循环；后台任务管理器收集有界原始字节。runner 等待直接子进程及标准流处理结束，输出收集完成后释放共享额度。

用户程序的普通非零退出属于命令结果，同步接口仍为 HTTP 200，SSE 仍以 `complete` 结束。启动失败、deadline 和输出超限属于 runner 错误，经过统一错误映射；内部系统错误不会直接暴露给客户端。

### 时间、取消与进程组

同步和 SSE 默认期限为 30 秒，可配置 1～30000 毫秒；后台提交默认 5 分钟，可配置 1～86400000 毫秒（24 小时）。省略或 null 使用对应默认值。共享解码和字段校验按模式传入默认期限和上限，先检查整数范围，再转换为 time.Duration；Runner 不依赖 HTTP 模式。Runner 将请求期限与父 context 组合，较早的 deadline 或取消触发取消流程；这不是 HTTP handler 或全部后代的硬结束期限。同步和 SSE 请求断开会传播取消，并等待 Runner 收尾后才释放共享额度。

后台在登记时建立管理器持有的有限 deadline，再启动执行 goroutine，不因延迟调度或 Runner 准备工作推迟期限。它不继承提交请求的 context；主动取消、输出超限、deadline 或 Agent 关闭触发原有收尾。HTTP 提交会立即结束，其传输超时与任务期限不同，无须放宽 Nginx 或 HTTP Server 的期限。sandbox TTL 独立计算，续期不延长任务期限，暂停不重置 deadline，解冻后可能立即进入超时收尾；实例删除或回收结束任务，不自动重启或恢复。

Linux runner 通过 `Setpgid` 为命令创建独立进程组，并把 `exec.Cmd.Cancel` 改为向 `-PID` 发送 SIGKILL。该回调由执行 context 的取消触发时，会尝试终止仍留在原进程组的进程；没有 SIGTERM 宽限期。

进程组用于取消传播，不是安全隔离或完整的进程树跟踪。主动创建新会话或离开该进程组的后代不在这一清理保证内；Agent 没有每命令 cgroup、独立身份或独立文件系统。命令之间也没有 workspace 锁或额外权限边界。

Runner 为 `exec.Cmd.WaitDelay` 设置固定的 1 秒预算。从执行 context 结束或 Go 观察到直接子进程退出时开始计时，以先发生者为准。预算耗尽后，Go 关闭仍打开的管道，并等待输出复制收尾。Runner 仍优先报告输出超限及已有的 context 错误。context 尚有效时，`exec.ErrWaitDelay` 使用统一的命令超时响应。普通非零退出继续返回程序退出码。共享额度在 Runner 和对应执行模式的输出收尾结束后释放。

直接子进程退出后，Go 的 context watcher 可能已经结束。此时 `WaitDelay` 通过关闭管道结束等待，仍持有管道的后代可能继续运行。SSE 写入和慢客户端继续受执行 context 与 HTTP 写入期限约束。见 [Go 1.25 的 Cmd 实现](https://github.com/golang/go/blob/go1.25.0/src/os/exec/exec.go)。

### 输出上限

HTTP 默认 stdout、stderr 各 64 KiB，每流可配置 1～1048576 字节。两流独立计数，并共享一次性的超限状态；恰好达到上限允许继续，出现额外字节时只转发剩余允许部分并取消执行。SSE 的 Base64 编码和帧开销不计入原始输出字节上限。

同步执行失败只返回错误 JSON，不携带已缓存的部分输出。SSE 可能已发送部分输出，再发送 `failure`。后台任务保存上限以内的原始字节，读取时按需编码为 Base64。底层 Go `command.Request` 的 timeout 或 output limit 为 0 表示不增加该项限制；HTTP 层始终应用有限默认值，并拒绝显式 0，不能用 HTTP 请求关闭限制。

## SSE 背压与终止

SSE 与同步接口共用校验、默认值、runner 和命令并发额度。参数合法且获得额度后，handler 设置 `text/event-stream`、`Cache-Control: no-cache` 和 `X-Accel-Buffering: no`，先 flush 响应头，再启动 runner。因此程序不存在也可能是在 HTTP 200 流内报告 `command_start_failed`。

stdout/stderr writer 复制每个输出块，并通过无缓冲 channel 交给 handler。只有 handler goroutine 写 HTTP 和 flush，避免两条流并发损坏 SSE 帧；慢客户端会使输出 writer 等待，背压可继续传到子进程管道，没有无限输出队列。输出块不对应文本行、一次程序写入或完整 UTF-8 字符，两流之间没有全局输出顺序保证。帧用 Base64 保留原始字节。

handler 另建带命令期限的 context，让等待 channel 的 writer 也能在 deadline 后退出。HTTP 写入还有 35 秒的绝对写入期限，流开始前重设一次，不会随每帧续期。客户端断开、写入或 flush 失败时结束处理，并取消、等待 runner；共享额度在收尾结束前保持占用。

传输正常时，命令以一个 `complete` 或 `failure` 事件终止。HTTP 响应开始后不能改状态码，故流内失败仍是 HTTP 200。连接中断时无法保证终止事件可达；客户端应把未收到终止事件的 EOF 视为结果未确认。SSE 没有 heartbeat、事件 ID、重放、重连续传或断开后的状态查询；需要独立生命周期时使用后台命令接口。

## 后台任务生命周期

任务管理器复用同一个 `CommandRunner` 和同步/SSE 的 limiter，不增加进程执行实现。提交先完成原请求校验，再在管理器锁内检查关闭、登记容量和执行额度，复制 argv/env 等可变输入并登记随机 ID，最后启动执行。登记是接受边界：之前已取消的请求不执行，之后即使响应丢失或连接关闭仍继续；没有自动重试或幂等提交保证。

管理器只在短临界区内登记、读取、取消和发布快照，不持锁等待进程。`running` 覆盖等待 Runner 启动、执行及取消收尾。查询和取消快照携带实际生效的 `timeout_ms`，终态保持原值。Runner 返回后才一次发布 `exited`、`failed` 或 `canceled`，到期沿 `failed / command_timeout` 发布；终态输出和结果不可变，自然退出返回成功时，晚到的取消不能改写结果。取消只请求 context 取消，不提前标记完成或释放额度。

登记表固定最多 16 条，运行中和终态共同计数。终态从完成时起保留 10 分钟，提交、查询和取消惰性删除到期结果，不淘汰运行中任务或未到期结果。任务在登记时就持有两条有界原始字节收集器，输出仅追加、不轮转、不删除前缀。旧状态查询仍只在终态按需编码完整结果，不长期保留完整 Base64 副本。查询、输出读取与取消不占用执行额度，满额时仍可操作。固定策略集中定义，仅测试注入较小容量和时钟。

任务 ID 与 PID 解耦，外部 ID 只用于登记表查询，取消通过 context。普通响应和日志不包含 stdin、env、完整命令或底层异常。登记表、任务状态和输出均不持久化，重启后 ID 失效；没有后台 SSE、事件重放、PTY 或跨重启恢复。任务仍受上述后代进程、管道和超时边界约束。

### 后台输出短轮询

`GET /v1/commands/{id}/output` 按 stdout/stderr 各自的原始字节偏移读取当前数据，每流缺省 16 KiB、最多 64 KiB。长度和偏移严格校验，未来偏移返回 400。服务端不保存读取游标，重读和断开不影响执行或保留期限。响应立即返回并禁止缓存；没有等待未来输出、长轮询或独立日志队列。

统一锁顺序为 `manager.mu → stdout.mu → stderr.mu`；写入只持有自身流锁，不反向获取管理器锁。范围读取在同一临界区观察任务状态、两流长度和选中数据，只复制本次范围，Base64 编码与 HTTP 写入均在解锁后完成。Runner 返回后按同一锁顺序封存两流并发布终态；封存后拒绝写入，旧终态接口可在锁外编码不可变原始字节。过期清理只移除登记引用，不破坏已取得的读取快照。

`has_more` 只描述本次已保存数据，running 暂无输出时 `eof=false`；终态且两流都读取到末尾才是 `eof=true`，不代表命令成功。偏移不按字符计数，客户端需逐流拼接字节再解码，也不能据此推断 stdout/stderr 的全局顺序。Python 等运行时仍需自身 flush，接口不解决程序内部输出缓冲。

## 文件操作数据流

文件 endpoint 只接受 GET/POST，并要求恰好一个有效 `path`，在命令额度之外另设上传/下载共享的 2 个请求额度。超出立即 429。每个请求通过 `os.OpenRoot("/workspace")` 打开根，文件操作使用 `os.Root` 完成。

路径必须是 workspace 相对路径，拒绝绝对路径、NUL、空段、`.`、`..` 和末尾斜杠。词法检查之外，`os.Root` 限制路径解析不能越出根，包括指向根外的符号链接；根内链接并非一概禁止。这是文件 API 的访问边界，不会限制用户命令对其他路径的直接操作，也不会把整个容器变成独立于宿主内核的安全边界。

### 上传

上传请求体为原始字节，单次最多 10 MiB（10485760 字节），不使用 multipart，不自动创建父目录。handler 在目标的同一目录以独占创建方式生成 `.upload-<random>` 临时文件，权限 `0600`，用 32 KiB 缓冲读写；读错误和磁盘写错误分别映射，超限或发布前取消不创建目标文件。

写完并关闭临时文件后，使用 `os.Root.Link` 发布目标，已有目标返回 409，不覆盖。两个并发上传同一路径时，只有一次发布可成功；这一规则也覆盖上传过程中其他写入者创建目标的情况。发布后删除临时名，并通过 defer 尝试清理失败路径的临时文件。

清理不是持久化事务：未执行 fsync，进程异常终止可能留下临时文件；发布成功后若临时名删除失败会返回 500，此时目标可能已经存在，客户端不能将错误等同于“未创建”。取消在发布前检查，但发布之后也可能出现客户端未确认结果。没有覆盖、重命名、删除、列表或目录创建 API。

### 下载

以 `O_NONBLOCK` 打开文件后先检查为普通文件，拒绝目录和其他特殊文件，避免 FIFO 等路径导致阻塞。先根据 stat 拒绝过大文件，再最多读取 `10 MiB + 1` 字节复查，防止检查后文件增长绕过上限。合格内容先缓存在内存，再以 `application/octet-stream`、精确 `Content-Length` 和 `Cache-Control: no-store` 返回。

下载保留原始字节，不提供 Range 或流式大文件传输。并发用户命令可以修改 workspace，下载不是一致性快照。10 MiB 是单次传输上限，不是 workspace 配额；命令仍可写出更大文件，持久卷也不会由 Agent 自动清理。

## 服务超时、健康与退出

| 设置              | 当前值 | 作用                                      |
| ----------------- | ------ | ----------------------------------------- |
| ReadHeaderTimeout | 5 秒   | 读取 HTTP 请求头                          |
| ReadTimeout       | 10 秒  | 读取请求，包括 body                       |
| WriteTimeout      | 35 秒  | HTTP 写入；SSE 在流开始前重设一次绝对期限 |
| IdleTimeout       | 60 秒  | keep-alive 空闲连接                       |
| shutdownTimeout   | 5 秒   | HTTP 关闭与后台 Runner 收尾共享的等待预算 |

`GET /healthz` 返回 HTTP 200 和 `{"code":200,"message":"ok","data":{"status":"ok"}}`，表示 Agent HTTP handler 可响应，不检查 Docker、workspace、剩余命令额度或代理入口。镜像 HEALTHCHECK 从容器内部调用它；Compose 也分别检查 Agent 和代理可达性。

main 接收 SIGINT/SIGTERM 后，`server.Run` 显式通知 `Handler` 停止后台提交并取消已接受任务，同时调用 `http.Server.Shutdown`。后台 Runner 和 HTTP 关闭共享最多 5 秒的等待预算，执行额度仅在 Runner 与输出收尾完成后释放。HTTP 超时则 `Close` 强制关闭连接；后台未完成或 HTTP 关闭失败均作为进程错误返回，不宣称全部进程已清理。监听失败也进入同样的后台收尾。仅调用 HTTP Shutdown 不能替代 Handler 的后台生命周期关闭；当前应用直接将 `NewHandler` 返回的 Handler 交给 `server.Run` 管理。

## 部署约束与验证范围

[固定 Compose](../../deploy/local/compose.yml) 给 Agent 配置非 root、只读根文件系统、全部 capability 移除、`no-new-privileges`、1 CPU、256 MiB 内存及相同 swap 上限、64 个 PID、32 MiB `/tmp` tmpfs 和独立 workspace 命名卷。Agent 仅接入预先核验为 internal bridge 的网络；代理连接该网络和入口网络，仅发布 `127.0.0.1:18081`。[启动脚本](../../deploy/local/run-local.sh) 从自身位置定位 Compose，并检查已有固定网络的类型与 internal 属性。

[代理配置](../../deploy/local/proxy.conf) 对文件和 SSE 关闭响应缓冲，文件上传还关闭请求缓冲并设 2 个文件连接额度。代理 body 上限为 11 MiB，读写超时为 40 秒，Agent 仍执行自身的请求和文件限制。入口代理对自身生成的项目错误使用相同的 JSON 结构。HTTP 解析阶段的错误可能由 Nginx 直接响应。

这些约束由容器部署施加。直接在宿主机运行 Agent 时，命令以宿主 Agent 用户权限执行。Agent 自身和固定 Compose 入口不做认证或 TLS，动态入口由代理验证实例 Token。宿主 Docker socket、凭证及任意宿主目录均须留在工作负载边界外。现有配置尚未经过完整威胁模型和隔离实验验证。workspace 没有磁盘配额。

现有测试覆盖 argv 与标准流、cwd/env、timeout/取消与原进程组、独立输出上限、共享额度、后台任务状态/保留/关闭竞态、SSE 帧/flush/断开，以及文件路径/符号链接、大小、并发冲突和失败清理。测试源码位于 [command](../../sandbox_agent/command/) 与 [server](../../sandbox_agent/server/)。Linux syscall、进程组和文件特殊类型检查依赖 Linux 环境，不能假定 Windows 原生环境支持。实际验证结果以 [开发进度](../PROJECT_PROGRESS.md) 的对应记录为准。

长期限单元测试使用 Go 1.25 `testing/synctest` 的虚拟时间和可控 Runner 验证登记 deadline、快照及取消收尾，不实际等待数十秒。真实长任务另行显式执行：先构建独立 Python 测试标签，再运行临时数据库、可信环境注册和专属实例的用例，不覆盖内置镜像或改变开发实例：

```bash
# 仓库根目录；现有 agent-sandbox-proxy:dev 须已支持认证及服务转发。
docker build --build-arg RUNTIME_BASE_IMAGE=python:3.12.15-alpine3.23 \
  -t agent-sandbox-python-long-task:dev ./sandbox_agent
cd control_plane
RUN_DOCKER_INTEGRATION=1 uv run --locked pytest tests/integration/test_long_background_command_integration.py -v
```

用例通过真实入口验证同一 HTTP 服务运行超过旧 30 秒上限、提交连接关闭后继续执行、占满共享额度后查询和取消仍可使用、取消后端口失效与额度复用，并覆盖暂停期间 deadline 到期。默认跳过 Docker 用例，清理仅针对记录的精确资源 ID 和完整归属标签；不以单元测试替代这条真实链路。
