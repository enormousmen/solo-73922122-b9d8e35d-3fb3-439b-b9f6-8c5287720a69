# FD/EMFILE 采样网关接入演练

一个本地演练系统：FastAPI 控制面管理一个低 `RLIMIT_NOFILE` 的 Linux TCP 回显进程。通过 API 打开并持有样例日志文件描述符，直到新连接的 `accept(2)` 实际返回 `EMFILE`；同时验证旧连接继续回显、新探测在 1 秒内收到 EOF/RST、接入线程不空转，以及关闭样例文件后原监听套接字自动恢复。

当**普通接入的 `accept(2)` 实际报出 `EMFILE`** 时，工作进程会在动用预留描述符名额之前冻结一份 FD 占用快照。值班员可通过 `GET /api/v1/drill/emfile-snapshot` 查看报错时间、占用总数和逐个 FD 的明细：样例日志标出路径，已接入的回显连接标出对端，其余 FD 归为 `other`。快照冻结保存，释放日志或断开连接后仍可查询，只在下一次普通接入报 `EMFILE` 时替换；回显进程重启后恢复“暂无记录”。

## 启动

```bash
docker compose up --build
```

- FastAPI/Swagger：<http://127.0.0.1:8000/docs>
- 健康检查：<http://127.0.0.1:8000/healthz>
- TCP 回显端口：`127.0.0.1:9000`

Compose 中的 `drill` 服务会启动 Uvicorn API，并由 API 拉起 `app/echo_worker.py`。回显进程在创建监听套接字前把自己的 `RLIMIT_NOFILE` 降到 `DRILL_NOFILE_LIMIT`（默认 `32`）。

## 一键演示全部关键断言

最快的服务端完整自检（一个请求完成旧连接、EMFILE 探测、计数、CPU 和恢复验证）：

```bash
curl -s -X POST http://127.0.0.1:8000/api/v1/drill/self-test | python3 -m json.tool
```

也可以从宿主机运行独立 TCP 演示脚本，验证 Compose 端口映射：

```bash
python3 scripts/demo.py
# 或依次执行服务端自检和宿主机 TCP 演示：
./scripts/demo-requests.sh
# 单独演示 EMFILE 占用快照的“暂无 -> 捕获 -> 释放/断连后仍在 -> 下次替换”：
python3 scripts/demo_snapshot.py
```

脚本只使用 Python 标准库，依次完成：

1. 检查 API 和回显进程健康。
2. 记录初始 EMFILE 计数。
3. 建立一条长连接并验证故障前回显。
4. 调用 `/api/v1/drill/exhaust` 打开样例日志直到描述符表满。
5. 在故障期间向旧连接发送数据并验证回显一致。
6. 只建立一条新探测连接，断言其在连接建立后 1 秒内收到 EOF 或 RST。
7. 通过 API 查询真实 `accept(2)` 返回 `EMFILE` 的累计次数。
8. 采样接入线程 CPU，确认没有忙等。
9. 调用 `/api/v1/drill/release` 关闭样例文件。
10. 用一条全新连接验证回显，确认原监听自动恢复。

可选参数：

```bash
python3 scripts/demo.py --api-base http://127.0.0.1:8000 \
                        --echo-host 127.0.0.1 \
                        --echo-port 9000
```

## 演示请求

JetBrains/VS Code REST Client 可直接使用 [`requests/demo-requests.http`](requests/demo-requests.http)。

等价的 curl 顺序：

```bash
# 健康与初始状态
curl -s http://127.0.0.1:8000/healthz | python3 -m json.tool
curl -s http://127.0.0.1:8000/api/v1/status | python3 -m json.tool

# 新回显进程、首次普通接入 EMFILE 之前：available=false，message 含“暂无记录”
curl -s http://127.0.0.1:8000/api/v1/drill/emfile-snapshot | python3 -m json.tool

# 占满回显进程的文件描述符名额
curl -s -X POST http://127.0.0.1:8000/api/v1/drill/exhaust | python3 -m json.tool

# API 从同容器发起一条新探测；故障期期望 outcome=eof 或 reset
curl -s -X POST http://127.0.0.1:8000/api/v1/probe \
  -H 'Content-Type: application/json' \
  -d '{"send_payload": false, "timeout_seconds": 1.0}' | python3 -m json.tool

# 故障期间查询实际 EMFILE 次数
curl -s http://127.0.0.1:8000/api/v1/metrics/emfile | python3 -m json.tool

# 查询本次普通接入 EMFILE 的 FD 占用快照（报错时间/总数/逐 FD 明细）
curl -s http://127.0.0.1:8000/api/v1/drill/emfile-snapshot | python3 -m json.tool

# 采样 1 秒接入线程 CPU；busy_spin_suspected 应为 false
curl -s 'http://127.0.0.1:8000/api/v1/drill/accept-loop-check?seconds=1.0' \
  | python3 -m json.tool

# 通过 API 关闭样例日志描述符
curl -s -X POST http://127.0.0.1:8000/api/v1/drill/release | python3 -m json.tool

# 释放样例日志后再次查询：仍是报错当时冻结的同一份快照，
# 已释放的样例日志路径、已断开连接的对端都还在，直到下一次普通接入 EMFILE
curl -s http://127.0.0.1:8000/api/v1/drill/emfile-snapshot | python3 -m json.tool

# 恢复后新连接成功回显
curl -s -X POST http://127.0.0.1:8000/api/v1/probe \
  -H 'Content-Type: application/json' \
  -d '{"payload": "recovery-echo", "expect_echo": true}' | python3 -m json.tool
```

原始 TCP 行为可用 `nc 127.0.0.1 9000` 观察；完整的长连接保持和计时断言由 `scripts/demo.py` 执行。

## 主要 API

| 方法 | 路径 | 行为 |
| --- | --- | --- |
| `GET` | `/healthz` | API 与受管回显进程健康状态 |
| `GET` | `/api/v1/status` | RLIMIT、PID/TID、监听 FD、样例 FD、FD 数、EMFILE 和回显指标 |
| `POST` | `/api/v1/drill/exhaust` | 打开样例日志直到 `open(2)` 返回 `EMFILE` |
| `POST` | `/api/v1/drill/release` | 关闭全部 API 打开的样例日志 FD |
| `POST` | `/api/v1/sample-files/open` | 打开指定数量，或 `{"fill_to_limit": true}` |
| `DELETE` | `/api/v1/sample-files` | 同 release |
| `GET` | `/api/v1/metrics/emfile` | 查询真实 accept EMFILE 累计次数（响应也带最近一次快照） |
| `GET` | `/api/v1/drill/emfile-snapshot` | 最近一次普通接入 accept EMFILE 当时的 FD 占用快照；无记录时 `available=false`（暂无记录） |
| `GET` | `/api/v1/drill/accept-loop-check?seconds=1` | 通过 `/proc` 采样接入线程 CPU/状态 |
| `POST` | `/api/v1/probe` | 发起一条 TCP 探测并分类 `eof`/`reset`/`echo`/`timeout` |
| `POST` | `/api/v1/drill/self-test` | 服务端执行完整旧连接/EMFILE/EOF/非忙等/恢复断言 |
| `POST` | `/api/v1/drill/restart` | 重启受管回显进程并重置其进程内计数 |

为方便手工调用，也提供无版本别名：`/api/status`、`/api/emfile-count`、`/api/fill`、`/api/close`、`/api/probe`、`/api/emfile-snapshot`、`/api/fd-snapshot`、`/api/snapshot`。快照接口另有 `/api/v1/metrics/emfile/snapshot`、`/api/v1/fd-snapshot` 等路径别名。

### EMFILE 占用快照结构

`GET /api/v1/drill/emfile-snapshot` 在有记录时返回 `available=true`，快照同时放在 `snapshot`/`data` 字段并平铺到响应顶层。`RLIMIT_NOFILE=32`、一条旧连接、26 个样例日志时典型结果：

```json
{
  "available": true,
  "snapshot": {
    "event": "normal_accept_emfile",
    "captured_at_unix": 1795691279.900605,
    "error_time": "2026-11-26T11:07:59.900605Z",
    "sequence": 1,
    "errno": 24,
    "occupied_total": 32,
    "rlimit_nofile_soft": 32,
    "category_counts": {"sample_log": 26, "echo_connection": 1, "other": 5},
    "rescue_fd_at_capture": 4,
    "details": [
      {"fd": 3, "category": "other", "kind": "listener", "target": "socket:[...]"},
      {"fd": 4, "category": "other", "kind": "rescue_descriptor", "target": "/dev/null"},
      {"fd": 5, "category": "echo_connection", "peer": "127.0.0.1:45932", "peer_port": 45932},
      {"fd": 6, "category": "sample_log", "path": "/var/lib/drill/sample-logs/sample-….log"}
    ]
  }
}
```

- `occupied_total == len(details)`；真实 `accept(2)` EMFILE 瞬间表已满，故通常也等于 `rlimit_nofile_soft`（默认 32）。
- 每个明细条目都有 `fd`、`category`（`sample_log` / `echo_connection` / `other`）、`type`、`kind` 和中文 `category_zh`；样例日志额外给 `path`，回显连接额外给 `peer`/`peer_host`/`peer_port`。
- 无记录时 HTTP 200，`available=false`、`snapshot=null`，`message` 含“暂无记录”。

## 实现行为

低上限下典型 FD 布局为：

```text
0,1,2      stdin/stdout/stderr（stdin/stdout 是 JSON 控制管道）
3          同一个 TCP listener，整个故障期间不重建
4          预留 /dev/null 描述符
5          故障前建立的旧回显连接
6..31      样例日志文件（RLIMIT_NOFILE=32 时）
```

关键机制：

1. **真实 EMFILE**：接入线程在非阻塞 listener 上经 `select()` 等待；可读后调用真实 `accept()`。描述符表满时内核返回 `EMFILE`，工作进程只在这个 `except errno.EMFILE` 分支增加 `emfile_total`。
2. **旧连接不受影响**：每条正常连接由独立回显线程服务，已分配的连接 FD 继续 `recv/sendall`。
3. **新探测快速结束**：发生 EMFILE 后，接入线程关闭预留 FD 4，用腾出的唯一名额接受排队中的探测连接，然后立即 `close()`。不发送数据的探测收到 FIN/EOF；若探测已写入未读数据，Linux 可能直接发 RST。两者均满足要求。
4. **不空转**：处理完一个 EMFILE 后回到阻塞式 `select()`。不能在表满时立刻再次 `accept()`：Linux 可能在发现队列为空前先遇到 FD 上限并持续返回 EMFILE，造成假象忙等。代码因此显式重新进入 `select()`；无新连接时线程状态为 `S`，CPU 采样为 0。
5. **自动恢复**：API 关闭样例文件后腾出大量 FD；listener 仍是 FD 3，`select()`/`accept()` 路径无需重启即可接受新连接并在线程中回显。
6. **故障期间可查询**：FastAPI 进程不受低 NOFILE 影响；工作进程的状态请求走已有 stdin/stdout FD。状态读取 `/proc/self/fd` 若自身遇到 EMFILE，会捕获并报告“描述符表已满”，不会导致状态接口失败。
7. **报错当时的占用快照**：主接入循环在普通 `accept()` 返回 `EMFILE` 的分支里、调用 `_recover_from_emfile()` 关闭预留 FD 之前，同步调用 `_build_emfile_snapshot()`。枚举 FD 时不使用会新开目录 FD 的 `listdir("/proc/self/fd")`（表满时它本身必报 EMFILE），而是对 `0..RLIMIT_NOFILE-1` 逐个做路径型 `readlink("/proc/self/fd/N")`——该系统调用不在本进程安装描述符，因此表全满也能拿到完整明细；实测 `enumeration=readlink-scan(procfs-listdir=EMFILE)`。样例日志按打开时记录的 FD/路径识别，回显连接按 accept 时登记的 `socket:[inode] -> 对端` 表识别（以 inode 为键，避免 FD 复用错标），listener、预留 `/dev/null`、0/1/2 控制管道等归入 `other`。快照只由普通接入 EMFILE 替换；用预留名额做的回收 accept 即使再报 EMFILE 也不覆盖它。快照是纯 JSON 冻结字典，所以关闭样例文件、客户端断开并注销连接后，旧内容仍原样可查；`/api/v1/drill/restart` 重启工作进程后清空。

## 本地无第三方依赖验证

工作进程有一个纯标准库集成检查：

```bash
python3 tests/worker_smoke.py
```

它会使用随机本地端口、`RLIMIT_NOFILE=32` 启动工作进程，并自动执行上述全部核心 TCP/FD 断言，以及快照“空记录 → 捕获 → 释放/断连后冻结 → 下次 EMFILE 替换”的断言。若环境中有 pytest，也可运行 `pytest tests/test_emfile_worker.py`。

## 交付前实测结果

本次交付环境为 Linux + Python 3.11.2，没有 Docker/Podman CLI、`/var/run/docker.sock`，且当前进程 `CapEff=0` 无法运行 dockerd；因此实际试跑采用等价的本地 Uvicorn（FastAPI 0.165 / Pydantic 2.14，依赖临时安装到 `/tmp/pydeps`，未写入系统 Python）+ 受管 `python -I app/echo_worker.py`，并另在 8010/9010 端口复跑了最终代码。

本次新增快照能力的实测：

- `python3 tests/worker_smoke.py`：`WORKER SELFTEST PASSED`
  - 启动后首次查询：`available=false`、`snapshot=null`、消息含“暂无”
  - EMFILE 后：`snapshot #1: total=32 categories={'sample_log': 26, 'echo_connection': 1, 'other': 5}`，`enumeration=readlink-scan(procfs-listdir=EMFILE)`
  - `occupied_total == len(details) == RLIMIT soft == 32`；旧连接对端端口能在 `echo_connection.peer_port` 中找到；预留 FD 4 以 `other/rescue_descriptor` 在册
  - 关闭旧连接并 release 26 个样例 FD 后，再次查询的快照与之前逐字段相等，已释放路径和已断开对端都保留
  - 再次 exhaust + 探测后快照变为 `#2`（sequence 增大、内容变化）
- `python3 scripts/demo_snapshot.py --api-base http://127.0.0.1:8010 --echo-port 9010`：`SNAPSHOT DEMO PASSED`（含先调 `/api/v1/drill/restart` 验证全新进程的空状态）
- `POST /api/v1/drill/self-test`：`ok=true`，八项检查全部 true，新增 `emfile_snapshot_captured_with_details` 与 `snapshot_frozen_after_release_and_disconnect`
- 14 个快照路径别名（`/api/v1/drill/emfile-snapshot`、`/api/v1/metrics/emfile/snapshot`、`/api/emfile-snapshot`、`/api/snapshot` 等）在无记录时均返回 200 + `available=false`
- 8 并发探测突发：全部 EOF 且 1 秒内返回；每次 EMFILE 都替换快照，快照始终 `total=32`、`len(details)=32`；释放后新连接 `outcome=echo, echo_matches=true`

原有能力无回归：

- `python3 scripts/demo.py` 对真实 FastAPI/Uvicorn 试跑：`DEMO PASSED`（探测 EOF 约 0.6–1.4 ms，接入线程空闲 1 秒 CPU `0.0 ms`，release 后回显恢复）
- `PYTHONPATH=/tmp/pydeps python3 -m pytest tests/ -q`：`1 passed`
- API 探测实测：不发数据 `outcome=eof`；先写 1 字节 `outcome=reset, errno=104 (ECONNRESET)`，均远小于 1 秒
- release 响应中原监听描述符保持 `listener_fd=3`
- `docker-compose.yml` 已用 PyYAML 解析，服务、端口、环境变量与命名卷结构有效；全部 Python 文件通过 `py_compile`

## 未完成项与边界

- 本沙箱没有 Docker/Podman CLI、容器 socket 且无 capability 运行 dockerd，因此**没有实际执行 `docker compose up --build`**；已验证 Compose YAML、Dockerfile（`COPY app`、`COPY scripts` 会带上新增演示脚本）和等价本地 Uvicorn + worker 全链路。首次在有 Docker 的环境运行时建议执行一次 `docker compose up --build`，然后：
  - `python3 scripts/demo_snapshot.py`（快照完整生命周期）
  - `python3 scripts/demo.py` 或 `./scripts/demo-requests.sh`（原有全部断言，末尾打印释放后的快照摘要）
- 这是本地演练工具，未配置认证、TLS 或多副本；不应暴露到不可信网络。
- EMFILE 计数与快照都是工作进程生命周期内的进程内状态；调用 `/api/v1/drill/restart` 或重启容器会清空并回到“暂无记录”。
- 快照对端信息来自工作进程 accept 时登记的 inode→对端表；若接入连接未经正常 accept 登记（例如直接构造的极端场景），对应 socket 明细会归为 `other/other_socket`。
- 样例日志文件默认保留在 Docker 命名卷 `drill-sample-logs` 中作为现场证据；如需清理可 `docker compose down -v`。
