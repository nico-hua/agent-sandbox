# Sandbox Agent API 与 curl 示例

本页对应 [Agent 路由](../../sandbox_agent/server/handler.go)、[命令处理](../../sandbox_agent/server/command_handler.go)、[SSE](../../sandbox_agent/server/command_stream.go) 和 [文件处理](../../sandbox_agent/server/file_handler.go) 的当前实现。内部数据流、安全边界和部署约束见 [设计](DESIGN.md)。本文示例使用 Linux/WSL 上的 Bash 和 curl。

## 配置实例入口与认证

### 控制面创建的动态实例

1. **向控制面查询实例入口。** 取创建实例时返回的 `sandbox_id`，用 GET 请求 `http://127.0.0.1:18083/v1/sandboxes/{sandbox_id}/endpoint`，将路径中的占位符替换为实际 ID。控制面默认允许匿名查询。若已启用管理员认证，这一步使用 `control_plane/.env` 中的 `AGENT_SANDBOX_API_KEY` 作为 Bearer Token。
2. **从响应确认地址和认证方式。** 将 `data.url` 用作请求基地址（下文的 `BASE_URL`）。查看 `data.auth_required`：为 `true` 时，保存同一响应的 `data.access_token`（下文的 `ACCESS_TOKEN`）；为 `false` 时，`data.access_token` 为 `null`。切换实例时重新查询。
3. **配置后续请求。** 受保护实例在 HTTP 客户端中选择 **Bearer Token** 认证，在 Token 栏只填 `data.access_token` 的值。若手动配置请求头，名称填 `Authorization`，值填 `Bearer`、一个空格和实例 Token。例如，执行命令时向实例基地址下的 `/v1/commands:run` 发送 POST，命令参数放在 JSON 请求体中。匿名实例选择“无认证”，省略下文 curl 示例的 `Authorization` 请求头。

控制面默认创建受保护的实例。在 `control_plane/.env` 设置 `AGENT_SANDBOX_INSTANCE_AUTH_ENABLED=false` 并重启控制面后，新实例使用匿名入口。已有实例继续沿用创建时的设置。

命令、SSE、后台任务和文件请求共用实例入口策略。启用认证时，实例入口的 Nginx 校验 Token 后移除认证头，再把请求转给 Go Agent。精确的 `GET /healthz` 允许匿名访问。[入口代理配置](../../ingress_proxy/proxy.conf.template)

**遇到 401 时看请求地址。** 查询控制面的 `/endpoint` 返回 401，检查管理员 key。调用实例的 `/v1/commands:run` 返回 401，检查请求头是否带上同一实例的 Token，此时命令还未执行。如果刚创建实例时查询入口返回 503，稍后重试。[控制面 API](../control_plane/API.md)

按实例认证模式选择可直接运行的 curl 示例，见[本机手动验证](#本机手动验证)。

## 地址与职责

Agent 提供以下路由。实例创建、状态查询、endpoint、续期和删除使用控制面的 URL，协议见 [控制面 API](../control_plane/API.md)，不发送到 Agent。

| 方法 | 路径 | 成功响应 |
| --- | --- | --- |
| GET | `/healthz` | 200 JSON 健康状态 |
| POST | `/v1/commands:run` | 200 JSON 命令结果 |
| POST | `/v1/commands:stream` | 200 SSE 前台输出流 |
| POST | `/v1/commands` | 200 JSON 后台命令 ID |
| GET | `/v1/commands/{command_id}` | 200 JSON 命令快照 |
| GET | `/v1/commands/{command_id}/output` | 200 JSON 当前输出字节范围 |
| POST | `/v1/commands/{command_id}/cancel` | 200 当前任务快照 |
| POST | `/v1/files?path=<relative-path>` | 200，`data: null` |
| GET | `/v1/files?path=<relative-path>` | 200 原始文件字节 |

JSON 顶层固定为 `code`、`message`、`data`。`code` 是与 HTTP 状态相同的整数。成功均为 HTTP 200，`message` 为 `ok`，业务对象位于 `data`。失败使用安全文案及 `data: null`，例如无有效 argv 的请求：

```json
{"code":400,"message":"argv must contain an executable","data":null}
```

任务 ID 格式正确但任务不存在时返回 HTTP 404。

```json
{"code":404,"message":"command not found","data":null}
```

Agent 未知路由也返回 HTTP 404。方法错误返回 HTTP 405 并保留 `Allow`。HTTP 传输协议层可能直接拒绝畸形请求，客户端断开后也可能收不到响应。裸 HTTP 客户端和已有镜像的切换步骤见 [运行手册](../control_plane/RUNBOOK.md#切换-http-响应协议)。

## GET /healthz

成功返回 HTTP 200、`Content-Type: application/json`：

```json
{"code":200,"message":"ok","data":{"status":"ok"}}
```

这里只检查 Agent HTTP handler 能响应，不检查 workspace、命令剩余额度、Docker 或外部代理。除 GET 外返回 405，并设置 `Allow: GET`。

## 命令请求：三种执行方式共用

同步、SSE 和后台命令提交只接受 POST；其他方法为 405，`Allow: POST`。请求体最多 1048576 字节（1 MiB），包含所有 JSON 字段和转义开销。只接受一个可解码的请求对象，拒绝未知字段、无效类型、非法 JSON 和后续第二个 JSON 值。建议发送 `Content-Type: application/json`；当前 handler 按 body 解码，不以该请求头作为校验条件。

```json
{
  "argv": ["sh", "-c", "printf '%s:' \"$NAME\"; cat"],
  "cwd": "/workspace",
  "env": {"NAME": "sandbox"},
  "stdin": "hello\n",
  "timeout_ms": 3000,
  "max_output_bytes_per_stream": 65536
}
```

| 字段 | 类型 | 缺省值与约束 |
| --- | --- | --- |
| `argv` | string array | 必填；至少一个元素，`argv[0]` 不能是空字符串。直接执行程序及参数，不隐式使用 shell |
| `cwd` | string | 省略或空字符串时继承 Agent 工作目录；控制面创建的实例中为 `/workspace`。可显式指定绝对或相对目录，不限于 workspace |
| `env` | object of string values | 在 Agent 继承环境上覆盖或增加，变量名大小写敏感；空值可覆盖为 `""`，不修改 Agent 环境 |
| `stdin` | string | 缺省为空；解码后的内容作为 stdin，读完 EOF。不是交互式输入流 |
| `timeout_ms` | integer | 同步/SSE 缺省 30000，允许 1～30000 毫秒；后台提交缺省 300000，允许 1～86400000 毫秒（24 小时）；执行 context 的取消期限，不是响应的硬期限 |
| `max_output_bytes_per_stream` | integer | 缺省 65536；允许 1～1048576 字节，stdout/stderr 各自独立计数 |

env 的变量名必须非空，不能包含 `=` 或 NUL；变量值不能包含 NUL。timeout 和输出上限的 `null` 与省略一样应用默认值，显式 0 或负数会返回 400，不能用来关闭限制。其他不能由 HTTP 校验提前发现的执行问题，例如程序不存在、不可执行或 cwd 不存在，同步调用返回 500，SSE 和后台任务仍在各自的业务数据中报告 `command_start_failed`。

同步、SSE 和后台命令共享一个执行额度，默认同时 4 条。启动参数 `-max-concurrent-commands` 可设为 1～1024。先校验请求，再获取额度，满额立即返回 429。查询与取消不占用执行额度。同步和 SSE 断线会取消执行，已登记的后台任务独立于提交请求。Runner 和输出收尾完成后才释放额度。

管道收尾预算固定为 1 秒，从执行 context 结束或 Go 观察到直接子进程退出时开始，以先发生者为准。如果命令正常退出后等待管道超时，同步接口返回 HTTP 504。仍连接的 SSE 客户端收到 `failure / command_timeout`，后台任务记录为 `failed / command_timeout`。详见 [时间、取消与进程组](DESIGN.md#时间取消与进程组)。

### POST /v1/commands:run

运行结束后返回 HTTP 200、`Content-Type: application/json`：

```json
{"code":200,"message":"ok","data":{"exit_code":7,"stdout":"out","stderr":"err"}}
```

`stdout` 和 `stderr` 分开返回；没有输出时是空字符串。`exit_code` 是用户程序的退出结果，普通非零退出仍是 HTTP 200，应由调用方检查。Linux 程序被信号终止而不属于 runner 取消错误时，底层退出结果也可能为 -1。

这是 JSON 文本接口，原始输出的非法 UTF-8 字节可能在 JSON 编码时被替换。需要保留二进制输出时使用 SSE 或后台结果的 Base64 字段，或把结果写入 workspace 后下载。

| HTTP | `message` 示例 | 含义 |
| --- | --- | --- |
| 400 | `request body must contain one valid JSON object` | 无效 JSON/字段、空 argv、无效 env、超出可配置范围 |
| 405 | `method must be POST` | 方法不是 POST |
| 413 | `request body exceeds 1048576 bytes` | JSON 请求体超过 1 MiB |
| 413 | `command output exceeded the limit` | stdout 或 stderr 超过单流上限，执行已取消 |
| 500 | `command could not be started` | 无法启动程序，或其他未单独分类的 runner 错误 |
| 429 | `too many commands are running` | 三种执行方式共享的命令额度已满 |
| 504 | `command execution timed out` | 命令执行期限到期，或正常退出后等待输出管道收尾超时 |

runner 错误返回统一 JSON，不附带已收集的部分 stdout/stderr。客户端断开或 context 取消时，handler 不再写响应。

### POST /v1/commands:stream

校验和并发错误发生在流开始前，仍按上表返回 JSON HTTP 错误。无法设置流写入期限时还可能返回 500 `command stream is unavailable`。通过准备阶段后，Agent 先 flush 以下上游响应头；Nginx 默认会消费或隐藏 `X-Accel-*`，客户端通过代理不一定看到 `X-Accel-Buffering`，详见 [Nginx 代理说明](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_hide_header)：

```text
HTTP/1.1 200 OK
Content-Type: text/event-stream
Cache-Control: no-cache
X-Accel-Buffering: no
```

每帧包含 `event:` 和一行 JSON `data:`，帧之间以空行分隔：

| `event` | `data` | 语义 |
| --- | --- | --- |
| `stdout` | `{"data_base64":"..."}` | 一块 stdout 原始字节的标准 Base64 编码 |
| `stderr` | `{"data_base64":"..."}` | 一块 stderr 原始字节的标准 Base64 编码 |
| `complete` | `{"exit_code":0}` | 正常运行结束；非零退出同样使用 complete |
| `failure` | `{"error":{"code":"...","message":"..."}}` | runner 失败，使用 `command_timeout`、`output_limit_exceeded` 或 `command_start_failed` |

HTTP 流一旦开始，失败事件仍为 HTTP 200，调用方必须读取终止事件，不能只检查状态码。普通情况下只有一个 `complete` 或 `failure` 作为终止；传输断开、写入或 flush 失败时无法保证终止帧送达。EOF 前没有终止帧表示结果未确认。

输出块边界不对应行、字符或一次程序写入；逐流按到达的顺序拼接解码后的字节，两流之间没有全局顺序保证。输出计数以 Base64 编码前的原始字节为准。超限时可能先收到不超过限额的部分输出，再收到 `failure`。

服务端通过无缓冲输出 channel 提供背压，慢客户端会阻塞输出处理；命令期限也约束等待 channel 交付输出块的 writer。HTTP 流有 35 秒绝对写入期限。断开会触发取消，并在 runner 收尾后释放共享额度，仍受上述[清理限制](DESIGN.md#时间取消与进程组)约束。没有 heartbeat、事件 ID、重放和自动重连语义。客户端使用 `curl -N` 或支持 POST 的流读取器；浏览器原生 `EventSource` 不能直接调用这个 POST 接口。

### POST /v1/commands

登记后台任务后立即返回 HTTP 200，不等待程序启动或退出：

```json
{"code":200,"message":"ok","data":{"command_id":"cmd_0123456789abcdef0123456789abcdef"}}
```

复用同步、SSE 的请求字段和通用校验，执行期限默认值与上限按模式区分：后台 `timeout_ms` 允许 1～86400000 毫秒（24 小时），缺省或 null 为 300000（5 分钟）。需要运行更久时显式指定较长期限；同步与 SSE 的缺省及上限均为 30000。显式 0、负数、超限、浮点数及错误类型返回 400。

程序不存在等执行错误通过后续查询返回，200 只表示任务已登记。登记前请求已取消则不启动；登记时建立由管理器持有的有限 deadline，再调度 Runner，排程或程序启动延迟不会额外延长期限。登记后任务归 Agent 管理，提交连接关闭不影响执行。提交响应丢失时任务可能已执行，不能据此自动重试；当前没有幂等键或 exactly-once 保证。

任务期限与 HTTP 请求超时、sandbox TTL 相互独立：提交立即返回，不需要提高 HTTP/Nginx 超时；续期实例不延长命令期限，暂停不重置期限，恢复后可能立即超时。实例删除或回收会结束容器内任务，Agent 重启后不恢复。长任务持续占用原共享执行额度，仍遵守每流输出上限，需控制日志量；不是永久任务、自动重启或服务托管能力。

登记表固定最多 16 条，包含运行中和已完成任务。终态从完成时起保留 10 分钟，在提交、查询（包括输出读取）或取消时惰性清理；读取不延长保留期，不淘汰运行中或未到期结果。任务仅存在于 Agent 内存，重启后不可查询或恢复。状态查询只在终态提供完整输出；运行中可通过 `/output` 短轮询读取，不支持后台 SSE、事件重放或 PTY。

| HTTP | `message` 示例 | 含义 |
| --- | --- | --- |
| 400 / 405 / 413 | `request body must contain one valid JSON object` / `method must be POST` / `request body exceeds 1048576 bytes` | 沿用命令请求校验 |
| 429 | `too many commands are running` | 共享执行额度已满 |
| 429 | `command registry is full` | 清理到期结果后登记表仍满 |
| 503 | `agent is stopping` | Agent 已开始关闭，拒绝新后台提交 |
| 500 | `command could not be accepted` | 无法安全登记任务 |

### GET /v1/commands/{command_id}

成功返回 HTTP 200。`command_id` 是随机、不透明标识，不是 PID。格式无效的 ID 返回 400。不存在或已过期的任务返回 404。只接受 GET，其他方法返回 405。

运行中只返回固定信息，不返回正在变化的输出：

```json
{"code":200,"message":"ok","data":{"command_id":"cmd_0123456789abcdef0123456789abcdef","status":"running","created_at":"2026-10-21T08:00:00Z","timeout_ms":300000}}
```

`running` 表示任务已接受且收尾尚未完成，不保证 OS 进程已经启动。`timeout_ms` 是实际生效的执行期限，在运行态、终态及取消响应中保持一致。`data` 中的终态快照带 `finished_at`、`stdout_base64`、`stderr_base64`，保留原始字节；时间统一为 UTC RFC 3339，可包含小数秒。空输出编码为 `""`。

```json
{"code":200,"message":"ok","data":{"command_id":"cmd_0123456789abcdef0123456789abcdef","status":"exited","created_at":"2026-10-21T08:00:00Z","timeout_ms":300000,"finished_at":"2026-10-21T08:00:01Z","exit_code":7,"stdout_base64":"b3V0","stderr_base64":""}}
```

| 终态 | 结果 |
| --- | --- |
| `exited` | Runner 正常返回，提供 `exit_code`；非零退出也属于此状态 |
| `failed` | 提供固定 `error`；错误码为 `command_start_failed`、`command_timeout` 或 `output_limit_exceeded` |
| `canceled` | Runner 确认管理器取消，`data.error.code` 为 `command_canceled`，文案为 `command was canceled` |

失败与取消仍保留上限以内的部分输出，不提供 `exit_code`。这些任务结果本身以 HTTP 200 查询返回。输出按 stdout/stderr 各自限制原始字节；超限触发取消，不增加无界输出缓存。终态一旦发布不再改变。

### GET /v1/commands/{command_id}/output

立即读取当前已经保存的 stdout/stderr 字节，不等待未来输出。成功为 HTTP 200，并设置 `Cache-Control: no-store`。参数仅允许以下三项，均按 ASCII 十进制整数解析，拒绝符号、空值、溢出、重复和未知参数：

| 参数 | 缺省值与约束 |
| --- | --- |
| `stdout_offset` | 0；stdout 原始字节起点，允许等于当前已保存长度 |
| `stderr_offset` | 0；stderr 原始字节起点，允许等于当前已保存长度 |
| `limit` | 16384；每条流本次最多返回 1～65536 个原始字节 |

偏移超过本次观察到的流长度或参数非法时，返回 400，不截断未来偏移。格式无效的 ID 返回 400，不存在或已过期的任务返回 404；其他方法返回 405、`Allow: GET`。

```json
{"code":200,"message":"ok","data":{"command_id":"cmd_0123456789abcdef0123456789abcdef","status":"running","eof":false,"stdout":{"data_base64":"Zmlyc3QK","next_offset":6,"available_bytes":6,"has_more":false},"stderr":{"data_base64":"","next_offset":0,"available_bytes":0,"has_more":false}}}
```

`data_base64` 是本次原始字节的标准 Base64，空数据为 `""`。`next_offset` 是读取结束的位置；`available_bytes` 是同一次观察中该流已保存的长度；`has_more` 表示 `next_offset < available_bytes`。所有偏移和长度都按原始字节计算，不按字符或 Base64 长度计算。

`eof` 只有在任务已终止、且本次已读到两条流的末尾时才为 true。running 暂无新输出时仍为 false；`has_more=false` 不代表以后不会继续写入。failed、canceled 的部分输出同样可读，`eof` 不代表命令成功。

调用方分别维护两条流的偏移，只在成功处理数据后推进到对应 `next_offset`。读取不消费服务端游标，相同偏移可重读，也不占用执行额度；读取断开不会取消任务。每流保留追加顺序，但不保证两流间的全局顺序。字节块可能切开 UTF-8 字符或一行文本，应先逐流拼接原始字节再解码。接口只能读取程序已写出的数据，Python 应使用 `-u` 或显式 flush。

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/commands/$COMMAND_ID/output?stdout_offset=0&stderr_offset=0&limit=16384"
# 下次分别使用响应中 stdout/stderr 的 next_offset。
```

输出仍受原单流上限限制，超限取消任务；不增加文件日志、长轮询、后台 SSE 或跨重启恢复。旧状态查询和终态取消响应继续提供完整 `stdout_base64`、`stderr_base64`。

### POST /v1/commands/{command_id}/cancel

运行中的任务返回 HTTP 200 和当前 `running` 快照，只表示已请求取消；Runner 和输出收尾结束前不发布终态、不释放执行额度。重复取消安全。终态再次取消返回 HTTP 200 和原结果，晚到的取消不会改写自然退出结果。格式无效的 ID 返回 400，不存在或已过期的任务返回 404；其他方法返回 405。

Agent 关闭时也会取消后台任务，并与 HTTP 关闭共享最多 5 秒的等待预算。超过预算会报告关闭失败，不能视为所有进程已经清理；仍受既有后代进程与管道边界约束。

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf background"],"timeout_ms":300000}' \
  "$BASE_URL/v1/commands"

# 将返回的 command_id 填入变量；只查询或取消已确认的任务。
COMMAND_ID=cmd_0123456789abcdef0123456789abcdef
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/commands/$COMMAND_ID"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -X POST "$BASE_URL/v1/commands/$COMMAND_ID/cancel"
```

在 Python 环境启动最多运行 10 分钟的 HTTP 服务，可显式提交：

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["python3","-u","-m","http.server","3000","--bind","0.0.0.0"],"timeout_ms":600000,"max_output_bytes_per_stream":65536}' \
  "$BASE_URL/v1/commands"
```

调用方保存返回的 command_id，通过[受控服务入口](../control_plane/API.md#查询受控-http-服务入口)访问，结束时显式请求取消并查询终态。服务必须监听 `0.0.0.0`；请求日志也计入输出额度。SDK 的连接与服务调用示例见 [Python SDK](../sdk/python.md#访问实例内的-http-服务)，目前没有后台任务方法封装。

## 文件请求：POST/GET /v1/files

`path` 必须恰好出现一次，是相对 `/workspace` 的非空路径。允许已有子目录中的文件；拒绝绝对路径、NUL、空路径段、`.`、`..` 和末尾 `/`。查询值按 URL 解码后的路径校验，路径包含特殊字符时应 URL 编码。

路径操作通过 `os.Root` 约束在 workspace 内，不能利用符号链接跳到根外；合法的根内符号链接不是一律拒绝。文件 API 的限制不适用于命令 API，命令可操作 Agent 用户有权访问的其他容器路径。上传/下载共享独立的 2 个并发请求额度，满额立即 429。

| 操作 | 请求/响应与限制 |
| --- | --- |
| POST 上传 | 请求体为原始字节，最多 10485760 字节（10 MiB），不是 multipart。成功为 200，`data: null`；不创建父目录，不覆盖已有路径 |
| GET 下载 | 只下载普通文件，最多 10 MiB；成功为 200 原始字节，`Content-Type: application/octet-stream`、精确 `Content-Length`、`Cache-Control: no-store` |

上传以同目录临时文件写完后再发布目标，并清理临时名；同名并发上传仅一个成功。下载先检查文件并将最多 `10 MiB + 1` 字节读入内存复查，再返回内容，不提供 Range。工作区没有磁盘配额，用户命令可以创建超过传输上限的文件。

| HTTP | `message` 示例 | 触发场景 |
| --- | --- | --- |
| 400 | `path must be a relative workspace file path` | 缺少/重复 path，或路径格式不合法 |
| 400 | `could not read upload body` | 不能完整读取上传 body，且请求未取消 |
| 400 | `path must refer to a regular file` | 下载路径不是普通文件 |
| 403 | `file cannot be read from workspace` | 无法在根内创建/读取，包括越界符号链接和权限拒绝 |
| 404 | `file does not exist` | 下载文件不存在，或上传父目录不存在 |
| 405 | `method must be GET or POST` | 不是 GET/POST；`Allow: GET, POST` |
| 409 | `file already exists` | 上传目标已存在，包含发布时的竞争 |
| 413 | `file exceeds 10485760 bytes` | 上传或下载超过 10485760 字节 |
| 429 | `too many file requests are running` | 两个文件请求均在处理 |
| 500 | `file could not be saved` | workspace 不可用、写入/关闭/读取/检查失败，或发布后的临时名清理失败 |

上传超限、读取/写入失败或发布前取消时会尝试清理临时文件，不发布部分目标。发布后临时名清理失败也可能返回 500，此时目标已经存在；请求取消或断开也不证明文件未创建。上传不是可恢复的持久化事务，Agent 崩溃时可能遗留临时文件。并发命令可以修改 workspace，下载不保证快照一致性。

## 本机手动验证

在 Linux/WSL 上按[快速开始](../../README.md#快速开始)启动控制面并创建 sandbox，已有实例可直接使用其 ID。

### 示例变量

将实例入口返回的 `data.url` 设为 `BASE_URL`。每组示例只执行一种：`data.auth_required` 为 `false` 时直接复制“无认证”命令；为 `true` 时，将同一响应的 `data.access_token` 设为 `ACCESS_TOKEN`，展开“使用实例 Token”运行。如果终端使用 HTTP 代理，请将 `127.0.0.1` 加入 `no_proxy`。在同一终端设置文件示例所需的名称。

```bash
TEST_ID="$(date +%s)-$$"
INPUT="curl-demo-$TEST_ID.txt"
OUTPUT="curl-demo-$TEST_ID-upper.txt"
BIN="curl-demo-$TEST_ID.bin"
LINK="curl-demo-$TEST_ID-escape"
```

保持这些变量在同一终端中，逐段运行后续命令。TEST_ID 用于生成不同文件名；文件 API 不会覆盖同名文件。下文的 sh 是客户端在 argv 中明确指定的程序，Agent 不会隐式执行 Shell。命令接口的 HTTP 200 也不代表命令退出码一定为 0，应同时检查 `data.exit_code`。

### 健康检查和命令执行

```bash
curl --noproxy 127.0.0.1 -i "$BASE_URL/healthz"
```

预期 HTTP 200，`data.status` 为 `ok`。

不传 cwd 时默认工作目录为 /workspace；显式指定 /tmp 则应改变工作目录：

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"]}' "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"],"cwd":"/tmp"}' "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"]}' "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"],"cwd":"/tmp"}' "$BASE_URL/v1/commands:run"
```

</details>

两次均应返回 HTTP 200、exit_code 0；stdout 分别为 /workspace 和 /tmp，均以换行结尾。无效 cwd 由 CommandRunner 拒绝：

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"],"cwd":"/workspace/does-not-exist"}' \
  "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["pwd"],"cwd":"/workspace/does-not-exist"}' \
  "$BASE_URL/v1/commands:run"
```

</details>

预期 HTTP 500，文案为 `command could not be started`。argv 参数中的空格和 Shell 特殊字符应作为普通文本传入：

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["printf","%s","$HOME; *.txt"]}' \
  "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["printf","%s","$HOME; *.txt"]}' \
  "$BASE_URL/v1/commands:run"
```

</details>

预期 HTTP 200，stdout 原样为 $HOME; *.txt。下面显式执行 sh，验证 env 覆盖、stdin、多流输出：

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf \"%s:\" \"$DEMO_NAME\"; cat; printf warning >&2"],"env":{"DEMO_NAME":"sandbox"},"stdin":"hello\n"}' \
  "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf \"%s:\" \"$DEMO_NAME\"; cat; printf warning >&2"],"env":{"DEMO_NAME":"sandbox"},"stdin":"hello\n"}' \
  "$BASE_URL/v1/commands:run"
```

</details>

预期 HTTP 200、exit_code 0、stdout 为 sandbox:hello 加换行，stderr 为 warning。env 只影响该次命令。所有可选字段还可放在同一请求中：

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf \"%s:\" \"$DEMO_NAME\"; cat"],"cwd":"/tmp","env":{"DEMO_NAME":"combined"},"stdin":"input","timeout_ms":3000,"max_output_bytes_per_stream":1024}' \
  "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf \"%s:\" \"$DEMO_NAME\"; cat"],"cwd":"/tmp","env":{"DEMO_NAME":"combined"},"stdin":"input","timeout_ms":3000,"max_output_bytes_per_stream":1024}' \
  "$BASE_URL/v1/commands:run"
```

</details>

预期 HTTP 200、exit_code 0、stdout 为 combined:input。分别检查自定义超时、输出上限和普通非零退出：

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["sleep","2"],"timeout_ms":100}' \
  "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["printf","%s","123456"],"max_output_bytes_per_stream":5}' \
  "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf out; printf err >&2; exit 7"]}' \
  "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["sleep","2"],"timeout_ms":100}' \
  "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["printf","%s","123456"],"max_output_bytes_per_stream":5}' \
  "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf out; printf err >&2; exit 7"]}' \
  "$BASE_URL/v1/commands:run"
```

</details>

预期依次为 HTTP 504（`command execution timed out`）、HTTP 413（`command output exceeded the limit`）和 HTTP 200（`data.exit_code` 为 7，stdout 为 out，stderr 为 err）。未提供限制时，同步与 SSE 默认超时 30 秒，后台默认 5 分钟，每流输出上限 64 KiB。显式给 0 会被拒绝。

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["true"],"timeout_ms":0}' "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' \
  -d '{"argv":["true"],"max_output_bytes_per_stream":0}' \
  "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["true"],"timeout_ms":0}' "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d '{"argv":["true"],"max_output_bytes_per_stream":0}' \
  "$BASE_URL/v1/commands:run"
```

</details>

两次均预期 HTTP 400，`data` 为 `null`。下例检查空 argv、无效环境变量名和超过服务端上限的配置。

**无认证**

```bash
curl -i -H 'Content-Type: application/json' -d '{"argv":[]}' "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' -d '{"argv":[""]}' "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' -d '{"argv":["true"],"env":{"BAD=NAME":"x"}}' "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' -d '{"argv":["true"],"timeout_ms":30001}' "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' -d '{"argv":["true"],"max_output_bytes_per_stream":1048577}' "$BASE_URL/v1/commands:run"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' -d '{"argv":[]}' "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' -d '{"argv":[""]}' "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' -d '{"argv":["true"],"env":{"BAD=NAME":"x"}}' "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' -d '{"argv":["true"],"timeout_ms":30001}' "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' -d '{"argv":["true"],"max_output_bytes_per_stream":1048577}' "$BASE_URL/v1/commands:run"
```

</details>

预期五次均为 HTTP 400，`data` 为 `null`，且均不启动命令。同步与 SSE 最大允许的 `timeout_ms` 为 30000，后台提交上限为 86400000。每流输出上限为 1048576 字节，HTTP 命令请求体最多为 1 MiB。

### 前台流式命令（SSE）

`POST /v1/commands:stream` 复用同步接口的 JSON 请求字段、参数校验、超时、每流输出上限和命令并发额度。使用 `curl -N`（`--no-buffer`）避免 curl 缓冲响应。这是 POST 接口，不能直接使用浏览器原生 `EventSource`。沿用文首配置的实例地址和认证信息。

**无认证**

```bash
curl -N -i --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf first; sleep 2; printf second"]}' \
  "$BASE_URL/v1/commands:stream"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -N -i --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf first; sleep 2; printf second"]}' \
  "$BASE_URL/v1/commands:stream"
```

</details>

预期 HTTP 200、`Content-Type: text/event-stream`。先看到第一段 stdout，约两秒后看到第二段 stdout，最后收到 `complete` 事件。事件形式如下（输出块边界不保证对应一次 `printf`）：

```text
event: stdout
data: {"data_base64":"Zmlyc3Q="}

event: stdout
data: {"data_base64":"c2Vjb25k"}

event: complete
data: {"exit_code":0}
```

`data_base64` 是原始输出字节的 Base64 编码；在 WSL 中可用 `printf '%s' 'Zmlyc3Q=' | base64 -d` 解出 `first`。不要假定单个事件正好是一行文本或完整 UTF-8 字符。上例显式执行 `sh`，Agent 不会隐式添加 Shell。

检查独立的 stderr 和普通非零退出码：

**无认证**

```bash
curl -N -sS --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf out; printf err >&2; exit 7"]}' \
  "$BASE_URL/v1/commands:stream"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -N -sS --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf out; printf err >&2; exit 7"]}' \
  "$BASE_URL/v1/commands:stream"
```

</details>

预期 stdout、stderr 事件分别出现，随后是 `event: complete` 和 `data: {"exit_code":7}`。超时或输出超限发生在流开始后，会发送 `failure` 终止事件；HTTP 状态仍为 200：

**无认证**

```bash
curl -N -i --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["sleep","5"],"timeout_ms":100}' \
  "$BASE_URL/v1/commands:stream"
curl -N -i --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["printf","%s","123456"],"max_output_bytes_per_stream":5}' \
  "$BASE_URL/v1/commands:stream"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -N -i --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["sleep","5"],"timeout_ms":100}' \
  "$BASE_URL/v1/commands:stream"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -N -i --max-time 10 -H 'Content-Type: application/json' \
  -d '{"argv":["printf","%s","123456"],"max_output_bytes_per_stream":5}' \
  "$BASE_URL/v1/commands:stream"
```

</details>

预期错误码依次为 `command_timeout` 和 `output_limit_exceeded`；后者最多先发送编码了 `12345` 的 stdout 事件。无法启动程序时也会收到 `failure`，错误码为 `command_start_failed`。流开始前的参数错误仍返回 JSON HTTP 错误：

**无认证**

```bash
curl -N -i -H 'Content-Type: application/json' \
  -d '{"argv":[]}' "$BASE_URL/v1/commands:stream"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -N -i -H 'Content-Type: application/json' \
  -d '{"argv":[]}' "$BASE_URL/v1/commands:stream"
```

</details>

预期 HTTP 400，`data` 为 `null`。测试客户端断开时，可运行下例并在看到第一段输出后按 Ctrl+C。

**无认证**

```bash
curl -N -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf ready; sleep 20"],"timeout_ms":30000}' \
  "$BASE_URL/v1/commands:stream"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -N -H 'Content-Type: application/json' \
  -d '{"argv":["sh","-c","printf ready; sleep 20"],"timeout_ms":30000}' \
  "$BASE_URL/v1/commands:stream"
```

</details>

断开后客户端不会收到终止事件。服务端触发取消，并在 Runner 收尾后释放命令并发额度。管道收尾与慢客户端的期限见 [时间、取消与进程组](DESIGN.md#时间取消与进程组)。此接口没有命令 ID 或断开后的状态查询。

### 后台任务

提交一个最多运行 30 秒的任务，从响应取得 ID，再查询状态、读取输出并请求取消。

**无认证**

```bash
COMMAND_ID=$(curl -fsS -H 'Content-Type: application/json' \
  -d '{"argv":["sleep","30"]}' "$BASE_URL/v1/commands" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["command_id"])')
curl -i "$BASE_URL/v1/commands/$COMMAND_ID"
curl -i "$BASE_URL/v1/commands/$COMMAND_ID/output?stdout_offset=0&stderr_offset=0&limit=16384"
curl -i -X POST "$BASE_URL/v1/commands/$COMMAND_ID/cancel"
```

<details>
<summary>使用实例 Token</summary>

```bash
COMMAND_ID=$(curl -H "Authorization: Bearer $ACCESS_TOKEN" -fsS -H 'Content-Type: application/json' \
  -d '{"argv":["sleep","30"]}' "$BASE_URL/v1/commands" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["command_id"])')
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/commands/$COMMAND_ID"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/commands/$COMMAND_ID/output?stdout_offset=0&stderr_offset=0&limit=16384"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -X POST "$BASE_URL/v1/commands/$COMMAND_ID/cancel"
```

</details>

### 上传、相对路径处理与下载

文件 API 的 path 是相对 /workspace 的路径。上传请求体是原始字节，成功返回 HTTP 200 和以下 JSON。同名文件返回 409。

```json
{"code":200,"message":"ok","data":null}
```

**无认证**

```bash
printf 'hello from curl\n' | curl -i --data-binary @- \
  "$BASE_URL/v1/files?path=$INPUT"
curl -i -H 'Content-Type: application/json' \
  -d "{\"argv\":[\"cat\",\"$INPUT\"],\"cwd\":\"/workspace\"}" \
  "$BASE_URL/v1/commands:run"
curl -i -H 'Content-Type: application/json' \
  -d "{\"argv\":[\"sh\",\"-c\",\"tr a-z A-Z < '$INPUT' > '$OUTPUT'\"],\"cwd\":\"/workspace\",\"timeout_ms\":3000,\"max_output_bytes_per_stream\":65536}" \
  "$BASE_URL/v1/commands:run"
curl -i "$BASE_URL/v1/files?path=$OUTPUT"
```

<details>
<summary>使用实例 Token</summary>

```bash
printf 'hello from curl\n' | curl -H "Authorization: Bearer $ACCESS_TOKEN" -i --data-binary @- \
  "$BASE_URL/v1/files?path=$INPUT"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d "{\"argv\":[\"cat\",\"$INPUT\"],\"cwd\":\"/workspace\"}" \
  "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d "{\"argv\":[\"sh\",\"-c\",\"tr a-z A-Z < '$INPUT' > '$OUTPUT'\"],\"cwd\":\"/workspace\",\"timeout_ms\":3000,\"max_output_bytes_per_stream\":65536}" \
  "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/files?path=$OUTPUT"
```

</details>

两个命令均应返回 HTTP 200、exit_code 0；cat 输出 hello from curl，下载结果是 HELLO FROM CURL（末尾有换行），Content-Type 为 application/octet-stream。这也验证相对文件路径按 cwd 解析。文件 API 只能访问 /workspace，但这一约束不适用于命令 API：命令仍可访问 Agent 用户有权限访问的其他容器路径。

二进制往返用 cmp 比较原始字节，不直接在终端显示：

**无认证**

```bash
LOCAL_BIN="$(mktemp)"
DOWNLOADED_BIN="$(mktemp)"
printf '\000A\377' > "$LOCAL_BIN"
curl -i --data-binary @"$LOCAL_BIN" "$BASE_URL/v1/files?path=$BIN"
curl -fsS "$BASE_URL/v1/files?path=$BIN" -o "$DOWNLOADED_BIN"
cmp "$LOCAL_BIN" "$DOWNLOADED_BIN" && printf 'binary round trip OK\n'
```

<details>
<summary>使用实例 Token</summary>

```bash
LOCAL_BIN="$(mktemp)"
DOWNLOADED_BIN="$(mktemp)"
printf '\000A\377' > "$LOCAL_BIN"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i --data-binary @"$LOCAL_BIN" "$BASE_URL/v1/files?path=$BIN"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -fsS "$BASE_URL/v1/files?path=$BIN" -o "$DOWNLOADED_BIN"
cmp "$LOCAL_BIN" "$DOWNLOADED_BIN" && printf 'binary round trip OK\n'
```

</details>

上传应返回 HTTP 200 和 `data: null`。cmp 返回 0 并打印 binary round trip OK。结束后仅清理这两个本地临时文件：rm -- "$LOCAL_BIN" "$DOWNLOADED_BIN"。它不会清理 workspace 卷。

### 错误与大小限制

**无认证**

```bash
printf 'again' | curl -i --data-binary @- "$BASE_URL/v1/files?path=$INPUT"
curl -i "$BASE_URL/v1/files?path=curl-demo-$TEST_ID-missing.txt"
curl -i "$BASE_URL/v1/files?path=..%2Fetc%2Fpasswd"
```

<details>
<summary>使用实例 Token</summary>

```bash
printf 'again' | curl -H "Authorization: Bearer $ACCESS_TOKEN" -i --data-binary @- "$BASE_URL/v1/files?path=$INPUT"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/files?path=curl-demo-$TEST_ID-missing.txt"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/files?path=..%2Fetc%2Fpasswd"
```

</details>

预期依次为 HTTP 409（`file already exists`）、HTTP 404（`file does not exist`）和 HTTP 400（`path must be a relative workspace file path`）。通过命令创建指向 workspace 外的符号链接后，用文件 API 下载会返回 HTTP 403（`file cannot be read from workspace`）。

**无认证**

```bash
curl -i -H 'Content-Type: application/json' \
  -d "{\"argv\":[\"ln\",\"-s\",\"/etc/passwd\",\"/workspace/$LINK\"]}" \
  "$BASE_URL/v1/commands:run"
curl -i "$BASE_URL/v1/files?path=$LINK"
```

<details>
<summary>使用实例 Token</summary>

```bash
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i -H 'Content-Type: application/json' \
  -d "{\"argv\":[\"ln\",\"-s\",\"/etc/passwd\",\"/workspace/$LINK\"]}" \
  "$BASE_URL/v1/commands:run"
curl -H "Authorization: Bearer $ACCESS_TOKEN" -i "$BASE_URL/v1/files?path=$LINK"
```

</details>

上传和下载单文件上限均为 10 MiB（10,485,760 字节）。下例用零字节测试超限，预期 HTTP 413（`file exceeds 10485760 bytes`），且不创建文件。

**无认证**

```bash
head -c 10485761 /dev/zero | curl -i --max-time 30 --data-binary @- \
  "$BASE_URL/v1/files?path=curl-demo-$TEST_ID-too-large.bin"
```

<details>
<summary>使用实例 Token</summary>

```bash
head -c 10485761 /dev/zero | curl -H "Authorization: Bearer $ACCESS_TOKEN" -i --max-time 30 --data-binary @- \
  "$BASE_URL/v1/files?path=curl-demo-$TEST_ID-too-large.bin"
```

</details>

上传的文件保存在该实例挂载的 `/workspace` 卷中。如需在另一个实例读回文件，先创建独立工作区，将两个实例依次绑定到同一个 `workspace_id`，并分别使用各自的入口。清理时只指定自己创建的测试文件。[独立工作区复用](../../README.md#5-独立工作区复用)
