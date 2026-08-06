# Dirextalk Updater

Dirextalk Updater 是 Dirextalk split 部署中由 root 管理的宿主机恢复与 Agent
发布边界。应用容器重启期间它仍持续运行，只监听 Unix Socket，不接受调用方提供的
shell、Compose 路径、输出目录、服务名、镜像、digest、仓库或 URL。

当前 daemon 只有一个正式运行时：
`/var/dirextalk-message-server/split` 下由 receipt 绑定的 split stack。它只观察和
修复安装 receipt 中记录的 message-server、Agent、extension-runner 与 core-runner
容器身份；三个 Agent 服务必须使用同一个不可变
`dirextalk/agent@sha256:...` 镜像。

第一版支持 Ubuntu 22.04 和 24.04 `linux/amd64`。

## 本地开发

普通开发需要 Go 1.24 或更高版本；正式发布固定使用 Go 1.24.13：

```text
go test ./...
go test -race ./...
go vet ./...
go mod verify
```

普通本地构建固定显示 `v0.0.0-dev+local`：

```text
go build -o dirextalk-updater ./cmd/dirextalk-updater
./dirextalk-updater version
```

`serve` 会在 Ubuntu 22.04/24.04 `linux/amd64` 之外 fail-closed；`version` 是可在
开发系统运行的只读命令。

## 运行配置

默认读取 `/etc/dirextalk-updater/config.json`：

```json
{
  "schema_version": 1,
  "state_dir": "/var/lib/dirextalk-updater",
  "socket_path": "/run/dirextalk-updater/http.sock",
  "control_token_file": "/etc/dirextalk-updater/control-token"
}
```

不存在 runtime layout 或 Compose 选择器，未知配置字段会被拒绝。使用 root 运行
`dirextalk-updater -config <路径> serve`。配置文件和 control token 必须是 root
所有、权限严格为 `0600` 的普通非符号链接文件；运行状态通过受限权限的原子替换
持久化。

split 输出目录必须由 root 所有且权限为 `0700`；`.env`、`.manifest`、
`.cleanup-receipt` 必须是 root 所有、权限为 `0400` 的普通文件，其身份与摘要必须
匹配已完成的 production receipt。输出目录与 wrapper 路径的每一级父目录都必须由
root 所有、不是符号链接，且不可被 group/world 写入。

安装必须提供三个固定、root 所有、不可被 group/world 写入的可执行文件：

- `/var/dirextalk-message-server/deploy/split-agent/scripts/update-agent-local.sh`
- `/var/dirextalk-message-server/deploy/split-agent/scripts/update-message-server-local.sh`
- `/var/dirextalk-message-server/deploy/split-agent/scripts/restart-agent-local.sh`

wrapper 依赖 Bash、coreutils、awk、grep、Python 3、jq、Docker Engine 和 Docker
Compose v2。

## Frozen Unix 控制 API

API 前缀固定为 `/_dirextalk/updater/v1/`，所有 control route 都要求 root-owned
control token。Message Server 从中台固定 `appId=1&channelId=agents` 记录获取权威
Agent 目标，严格验证 canonical `version` 与 `preVersion`，再用现有 status 请求中的
`agent_version` 和 `agent_minimum_server_version` 传给 updater。updater 不扫描本机
channel，也不访问 GitHub。

status 的六个字段都必须存在且类型严格：

```json
{
  "current_version": "v1.1.1",
  "current_schema_version": 2,
  "current_schema_compat_version": 1,
  "client_version": "v1.0.2",
  "agent_version": "v1.0.1",
  "agent_minimum_server_version": "v1.1.1"
}
```

updater 只从 receipt 绑定的运行中容器及其 OCI version label 读取当前 Agent 与
Message Server 版本。存在兼容的新 Agent 时，只返回一个带 15 分钟 opaque plan
token 的 `agent_upgrade` operation。plan 绑定当前 Agent 版本、目标 Agent 版本和最低
Message Server 版本；`client_version` 不是 Agent 兼容门。

Agent apply 只接受：

```json
{
  "plan_token": "opaque-token",
  "idempotency_key": "小写 UUID",
  "confirm": "apply_release_change"
}
```

plan token 与 job bearer 只持久化 hash。创建任务与 `upgrading` 期望状态原子提交，
同时只允许一个活动任务；首次 apply 会取消并等待 watchdog repair 释放互斥门，再检查
运行时后提交任务。同 key replay 只轮换 bearer，不取消 repair。

updater 调用更新 wrapper 时只传三个固定参数：

```text
/var/dirextalk-message-server/split <目标版本> <最低服务端版本>
```

wrapper 会独立复核 receipt 绑定、运行中的 Message Server OCI 版本满足最低要求，
并负责单镜像迁移、三容器重建、健康检查、receipt/environment 提交和精确回滚事务。
退出码 `0` 表示成功，`3` 表示预期负向结果，`1` 表示基础设施或回滚失败。非零退出
后，updater 会重新检查受保护的 receipt 与容器：旧版本健康记为 `rolled_back`，目标
版本健康则闭合中断成功，无法验证时进入 maintenance。

watchdog 使用同一组 receipt-bound 身份，不发现 Release、不拉取 `latest`、不扩大
修复范围。它只在期望状态为 `running` 时工作：连续三次观察失败才修复，十分钟内
最多三次，耗尽后进入十五分钟 degraded cooldown。

空 `{}` status 请求会从同一 receipt-bound 容器与不可变环境身份读取 Message Server
版本。direct target-version job 仅以如下固定参数调用 wrapper：

```text
/var/dirextalk-message-server/split <target-version>
```

wrapper 只从 target version 推导
`docker.io/dirextalk/message-server:<target-version>`，解析不可变 repository digest，
通过 canonical split Compose 文件只重建 `message-server` 服务，并事务提交受保护的
image attestation、manifest、环境与 cleanup receipt。任何 mutation 前都会先写入
durable journal；进程或主机中断后以同一 target 再次调用时，会依据该 journal 完成目标
提交，或精确恢复旧不可变镜像及受保护 control files。退出 `0` 表示成功，`3` 表示预期
负态，`1` 表示基础设施或回滚失败。updater 在记录成功、旧 runtime 仍可用或
maintenance 前始终重新检查 receipt-bound runtime。正式命令不接入旧 Compose
runtime，配置或 API 也无法选择它。

## 发布资产

稳定 `vX.Y.Z` tag 会在 `ubuntu-24.04` 使用 Go 1.24.13 构建并验证两个逐字节相同的
静态 `linux/amd64` 二进制，只发布：

- `dirextalk-updater-linux-amd64`
- `dirextalk-updater-linux-amd64.sha256`
- `dirextalk-updater-release.json`

清单绑定版本、源码 commit、构建时间、操作系统、架构、Ubuntu 版本、资产名与
SHA-256。安装器必须解析正式 tagged release 并校验清单与摘要，不能把可移动的
`latest` URL 当作不可变安装目标。

构建时间取 tag commit 的 UTC 时间。该 commit 的干净工作区可使用与 CI 相同的
合同构建：

```text
VERSION=v1.0.0 COMMIT=<完整commit> BUILD_TIME=<commit的UTC时间> scripts/build-release.sh
```

GitHub Actions 与 Go 版本固定规则见
[dependency-pins.md](.github/dependency-pins.md)。
