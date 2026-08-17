# Dirextalk Updater

Dirextalk Updater 是 split 部署中由 root 管理的宿主机恢复与发布边界。它只监听
Unix Socket，不接受调用方提供的 shell、Compose 路径、输出目录、服务名、镜像、
digest、仓库或 URL。

正式运行时只有 `/var/dirextalk-message-server/split` 下由 receipt 绑定的 stack。
updater 只观察和修复 receipt 中记录的 Message Server、Agent、extension-runner 和
core-runner；三个 Agent 服务使用同一个已准备的 `dirextalk/agent:vX.Y.Z` 正式发布镜像、三个
独立容器，受保护运行时记录预期正式版本和源码 revision，updater 核对对应 OCI 标签。

第一版支持 Ubuntu 22.04/24.04 `linux/amd64`。普通开发需要 Go 1.24 或更高版本，
正式发布固定 Go 1.24.13：

```text
go test ./...
go test -race ./...
go vet ./...
go mod verify
```

## 运行配置

默认配置为 `/etc/dirextalk-updater/config.json`：

```json
{
  "schema_version": 1,
  "state_dir": "/var/lib/dirextalk-updater",
  "socket_path": "/run/dirextalk-updater/http.sock",
  "control_token_file": "/etc/dirextalk-updater/control-token",
  "watchdog_enabled": false
}
```

未知字段会被拒绝。配置与 control token 必须是 root 所有、权限严格为 `0600` 的
普通非符号链接文件；状态通过受限权限的原子替换持久化。只接受当前状态 schema，
不执行旧状态 migration。
`watchdog_enabled` 是 root-owned 配置，默认值为 `false`。默认状态下 daemon 仍可
处理显式控制/任务并完成既有任务的自动恢复，但不会周期性检查服务或自主修复/重启
服务。只有宿主机管理员明确将其设为 `true` 时才启用常驻 watchdog。

## 冻结 Unix 控制 API

API 前缀是 `/_dirextalk/updater/v1/`，所有 control route 都要求 root-owned control
token。经认证的 Message Server 负责取得中台授权目标；updater 不发现本地发布渠道，
也不访问 GitHub。

`POST /control/status` 只接受 `{}`，仅返回 updater 自身的可用/就绪状态、期望状态、
活动任务和 watchdog 状态；它不读取或展示 Message Server、Agent 版本：

```json
{
  "available": true,
  "updater_ready": true,
  "desired_state": "running",
  "watchdog": {
    "status": "healthy",
    "degraded": false,
    "cooldown_until": null,
    "last_observed_at": null,
    "error_code": ""
  }
}
```

活动任务通过 `active_job.component` 明确属于 `server` 或 `agent`，并保留任务自己的
当前/目标版本与可用状态。组件接口负责 current/latest 版本展示，因此组件不健康不会
让 updater 状态接口本身不可用。

`POST /control/jobs` 严格只接受五个字段：

```json
{
  "component": "agent",
  "target_version": "v1.0.2",
  "minimum_server_version": "v1.2.0",
  "idempotency_key": "2d4d8444-2b3d-4f8f-8503-910f58b5b1df",
  "confirm": "apply_release_change"
}
```

`component` 只能是 `server` 或 `agent`。server 任务要求
`minimum_server_version` 存在且为空字符串；Agent 任务要求该字段是认证 Message
Server 提供的 canonical 非空版本。updater 获得宿主机 mutation gate 后，从受保护的
receipt、环境文件、三个容器身份以及共享镜像发布身份推导当前 Agent 版本，但不要求
现有 Agent runners 健康，从而允许损坏的 runner 进入 canonical 恢复更新。同时 updater
会单独重新检查 receipt-bound Message Server 的精确身份与健康状态，不满足 stable
最低版本就拒绝排队。开发渠道 Message Server receipt 可用于同渠道服务端更新，但不能
满足 Agent 的 stable 最低版本。两个组件的 target 都必须 canonical 且高于各自实际当前版本。

幂等键同时绑定 component、target 和 Agent minimum；幂等重放仍使用相同
`/control/jobs` DTO，只轮换 job bearer。任务创建与 `upgrading` 状态原子提交，同时只
允许一个活动任务。不接受 plan token、client version、release discovery、独立 replay
route 或兼容请求。

server wrapper 参数固定为：

```text
/var/dirextalk-message-server/split <目标版本>
```

Agent wrapper 参数固定为：

```text
/var/dirextalk-message-server/split <目标版本> <最低服务端版本>
```

Agent wrapper 负责同一镜像的三容器更新。两个 wrapper 均使用退出码 `0` 表示成功、
`3` 表示激活前的预期负态、`1` 表示基础设施失败。失败的 apply 由 wrapper 恢复并验证
receipt 绑定的原版本；后置检查确认原版本健康时，updater 最多执行三次完整更新。三次
均失败后任务记录为失败，但原版本继续以 running 提供服务；只有原版本也无法安全验证时
才进入 maintenance。exit `3` 仅在后置检查仍为原版本时保持 running 预期负态。
updater 不备份、保留或删除应用镜像。新运行时健康且 receipt 提交后，由受保护 wrapper
精确清理已无引用的旧镜像；updater 与 wrapper 都不得执行全局 prune，也不得强制删除
共享镜像。

Agent runner 健康仅在更新前准入阶段放宽。成功更新、重试/回滚判定以及 watchdog
观察仍要求精确绑定的 Message Server、Agent、extension-runner、core-runner 全部通过
原有完整健康检查。

仅当 root 配置明确将 `watchdog_enabled` 设为 `true` 时，watchdog 才使用
receipt-bound 身份，不发现 release、不拉取 `latest`、不扩大修复范围；只由单一五分钟
ticker 触发 reconcile，Docker event 不会额外触发监测，并且仅在 desired state 为
`running` 时修复。默认关闭。

## 发布资产

稳定 `vX.Y.Z` tag 固定用 Go 1.24.13 在 Ubuntu 24.04 构建并发布：

- `dirextalk-updater-linux-amd64`
- `dirextalk-updater-linux-amd64.sha256`
- `dirextalk-updater-release.json`

安装器必须解析正式 tag 并校验清单与 SHA-256，不能从可移动的 `latest` URL 安装。
