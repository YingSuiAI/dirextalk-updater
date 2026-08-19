# 统一发布控制契约

本契约只覆盖 updater 与经 control token 认证的 Message Server 之间的 Unix Socket
边界。中台版本查询归 Message Server；updater 不查询渠道、不访问 GitHub。

## 状态

`POST /_dirextalk/updater/v1/control/status` 只接受 `{}`。响应只表示 updater 自身
availability/readiness、desired state、active job 与 watchdog；不读取或展示 Message
Server/Agent 版本。存在活动任务时带 `active_job.component=server|agent` 以及该任务的
当前/目标版本。

不接受调用方版本、Agent 目标、plan、操作或基础设施选择字段。

## 创建任务

`POST /_dirextalk/updater/v1/control/jobs` 严格要求五个字段：

- `component`：`server` 或 `agent`。
- `target_version`：目标组件的 canonical 新版本。
- `minimum_server_version`：server 任务必须为空；Agent 任务必须是 Message Server
  从中台 Agent channel 取得的 canonical 非空最低服务端版本。
- `idempotency_key`：canonical 小写 UUID。
- `confirm`：固定为 `apply_release_change`。

创建 Agent 任务前，updater 在获得 host mutation gate 后，从受保护 receipt、env、
三容器身份与共享镜像发布身份推导当前 Agent 版本，不把现有 runners 健康作为准入门，
因此 canonical wrapper 可以修复不健康的源版本；它仍重新检查精确 receipt-bound 且健康
的 Message Server 真实版本并执行 stable 最低版本 gate，开发渠道 Message Server
receipt 不能满足该 gate。幂等键绑定 component、target 和 Agent minimum；同 DTO
重放只轮换 job bearer。没有 plan token、client version、独立 replay route、兼容层或
状态 migration。

## 执行

server 与 Agent 分别调用固定 wrapper。Agent 仍是同一个 Agent 镜像、三个隔离容器。
wrapper 退出 `0/3/1` 分别映射成功、预期负态、基础设施/单向事务失败；updater 在闭合任务
前仍执行完整 receipt-bound runtime 健康检查，且据此决定成功、重试、恢复或 maintenance。
