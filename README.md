# 管理入口试改台（本地 HTTP 网关）

值班员远程改网关时，最怕的是管理入口断线后改不回来。这个项目提供一个本地
Flask 网关 + 网页控制台：先在**限时试改**里把管理入口临时指向新目标，只有经
本次试改路径探测成功，才能在限时内确认并落库；超时、取消或进程重启都会自动
恢复上次已确认的目标。

## 快速开始

```bash
docker compose up --build -d
# 打开 http://localhost:8000
```

首次启动会在 SQLite 中写入两个默认目标（`http://mock-normal:8080`）。数据保存
在命名卷 `gateway-data` 的 `/data/gateway.db` 中，重建容器不会丢失已确认配置。

预置的转发目标：

| 预置 | 容器地址 | 行为 |
| --- | --- | --- |
| 正常 | `http://mock-normal:8080` | 立即返回 200，应答带源站连接编号 `conn_id` |
| 慢响应 | `http://mock-slow:8080` | 约 5 秒后返回 |
| 写入断连 | `http://mock-drop:8080` | GET 正常；POST/PUT/PATCH/DELETE 时直接断开 TCP |
| 不可达 | `http://mock-unreachable:8080` | 该端口无监听，连接被拒绝 |

每个源站都会在应答体和 `X-Mock-Connection` 响应头里返回该 TCP 连接的编号
`conn_id`：多次请求编号相同，即说明网关复用了同一条 HTTP/HTTPS 连接。

在网页“发起试改”里点预置按钮即可填入地址。确认时限默认 60 秒，可通过
`DEADLINE_MIN_SECONDS` / `DEADLINE_MAX_SECONDS` 调整范围。

## 网页与接口

打开 `/` 是控制台，包含：

- 当前“已保存”和“实际生效”的管理入口目标，以及业务入口目标；
- 发起试改（目标 + 确认时限，同一时间只允许一笔试改）；
- 进行中试改的倒计时、探测框和“确认并保存 / 取消试改”；
- 业务入口独立保存；
- 最近的配置审计记录。

网关转发路径：

| 路径 | 用途 |
| --- | --- |
| `/mgmt/...` | 管理入口流量。试改期间临时指向候选目标，确认前不落库；一次性连接，不做 keep-alive |
| `/app/...` | 业务入口流量，使用已保存的业务目标；走有总上限的 keep-alive 连接池 |
| `/mgmt-trial/<试改编号>/probe?path=/x` | 唯一计入确认的探测路径，绑定当前试改并转发到候选目标 |

## 业务连接池（`/app`）

巡检和发布是高频重复请求，业务入口的转发复用与源站之间的 HTTP/HTTPS
连接，实现在 `gateway/pool.py` 与 `gateway/forwarding.py`：

- **连接复用**：同一源站（scheme+host+port）的空闲连接被保留并复用，应答头
  `X-Gateway-Connection-Reused` 为 `1` 表示本次复用了已有连接，`0` 表示新建。
- **总上限**：`BUSINESS_CONNECTION_LIMIT` 是业务上游连接的硬上限，**建连中、
  使用中、空闲**的连接都计入同一个总数。池统计可在 `/api/status` 的
  `business_pool` 字段查看（`total/in_use/idle/waiting/connects/reuses/evictions`）。
- **转发期间换目标**：值班员在转发进行中从面板保存新业务目标即可。已拿到连接
  名额的请求继续走原目标；仍在排队等名额的请求在每次被唤醒时重新读取已保存
  目标，因此改走新目标。应答头 `X-Gateway-Target` 标注该请求实际使用的目标。
- **满额回收**：总数已满且新目标没有空闲连接时，网关关闭一条**其他旧源站**的
  空闲连接腾出名额（统计中的 `evictions`），保证换源不会死锁；正在使用的连接
  不会被强制中断。
- **排队超时即 503**：请求从入队起等待 `BUSINESS_QUEUE_TIMEOUT_SECONDS`
  （默认取 `FORWARD_TIMEOUT_SECONDS`）仍未拿到名额，返回 503
  （`error=upstream_slot_timeout`），过期请求**绝不回源**（不会新建任何上游
  连接）。排队预算与拿到名额后的 `BUSINESS_SOCKET_TIMEOUT_SECONDS` 单次 socket
  操作超时相互独立，长时间排队不会挤占实际回源的读写时间。
- **断连处理**：上游断连时丢弃该连接并释放名额；若失败发生在首个字节发送之前，
  最多换新连接重试一次（兼容对端静默关闭的空闲 keep-alive 连接，统计
  `stale_retries`）；**一旦已经开始发送，写请求绝不自动重发**，直接返回 502。
- **完整应答转发**：读取完整响应体后再把连接归还池中，无 `Content-Length`/
  `Transfer-Encoding` 分帧的响应不回收连接；上游的真实状态码（含 4xx/5xx）与
  应答头按原规则原样转发。

面板的“业务连接池”卡片实时显示名额占用与累计计数，“并发试发”可一键发起多个
并发 `/app` 请求并汇总每个应答的源站连接编号，配合业务目标保存即可观察复用、
排队换源与满额回收。

JSON 接口（控制台使用，也可用 curl）：

```bash
curl -s localhost:8000/api/status
curl -s -X POST localhost:8000/api/trials -H 'Content-Type: application/json' \
  -d '{"target":"http://mock-normal:8080","deadline_seconds":60}'
curl -s 'localhost:8000/mgmt-trial/<id>/probe?path=/health'
curl -s -X POST localhost:8000/api/trials/<id>/confirm
curl -s -X POST localhost:8000/api/trials/<id>/cancel
curl -s -X POST localhost:8000/api/config/business -H 'Content-Type: application/json' \
  -d '{"target":"http://mock-slow:8080"}'
curl -s 'localhost:8000/api/history?limit=20'
```

## 安全规则（代码中的实现位置）

| 规则 | 实现 |
| --- | --- |
| 同一时间只开一笔试改 | `TrialManager._trial` 单槽位 + 状态锁；第二笔返回 409 |
| 确认前候选目标不落库 | 候选只存在进程内存的 `Trial` 中；SQLite 只写确认值 |
| 只有本次试改路径的探测成功才能确认 | `/mgmt-trial/<id>/probe` 绑定当前试改编号；探测结果必须 `ok`、属于同一试改、且在时限内完成（`TrialManager.probe`） |
| 确认须在限时内 | `TrialManager.confirm` 用单调时钟校验 `expires_mono` |
| 超时回退 | 每次读取路由/状态时 `_expire_locked` 丢弃过期试改；管理入口回到已保存值 |
| 重启回退 | 试改状态只在内存；启动时 `ConfigStore.discard_open_trial` 清掉上次未确认的标记并记审计 |
| 晚到的探测不能用于下一笔 | 探测结果带发起时的试改编号，完成时编号或时限不匹配即丢弃（`counts_for_confirmation=False`） |
| 试改期间可改业务入口 | 业务目标直接写 SQLite，独立于管理试改快照 |
| 管理回退保留业务改动 | 回退/超时/确认都只操作 `management_target` 键 |

另外：

- 单进程约束：试改状态在进程内存中，因此同一数据库只允许一个网关进程。
  `gateway/instance_lock.py` 用 `flock` 拒绝第二个进程；Dockerfile 固定
  `--workers 1`。
- 目标地址校验：只允许 `http`/`https`，拒绝带用户名密码、片段和空白的目标；
  探测路径只能是相对路径，防止绕过候选目标。
- 探测与转发都不自动跟随上游 3xx，真实应答（含 4xx/5xx）原样返回；只有 2xx/3xx
  才算探测成功。
- 每次试改开始、探测、确认、超时、取消、重启丢弃都会写审计记录。

## 本地开发与自测

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q                       # 46 个自测
python wsgi.py                  # 开发时直接跑（默认 :8000，数据库 /data）
```

自测使用真实的 Flask 应用、真实 SQLite 文件和本地真实 HTTP 上游，没有 mock
转发路径；覆盖正常确认、失败/500/超时探测、单笔试改、超时回退、进程重启回退、
晚到探测隔离、业务改动保留、网关路由、输入校验、单实例锁，以及业务连接池的
连接复用、总上限计数、满额换源回收、排队改走新目标、排队超时 503 不回源、
写入断连不重发、发送前失效只重试一次。

## 配置项

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_DB` | `/data/gateway.db` | SQLite 路径 |
| `DEFAULT_MANAGEMENT_TARGET` | `http://mock-normal:8080` | 首次启动的默认管理目标 |
| `DEFAULT_BUSINESS_TARGET` | `http://mock-normal:8080` | 首次启动的默认业务目标 |
| `PRESET_TARGETS` | 三个预置 | JSON 数组，覆盖网页预置按钮 |
| `DEADLINE_MIN_SECONDS` | `5` | 确认时限下限 |
| `DEADLINE_MAX_SECONDS` | `300` | 确认时限上限 |
| `PROBE_TIMEOUT_SECONDS` | `10` | 单次探测超时 |
| `FORWARD_TIMEOUT_SECONDS` | `20` | 管理入口转发请求超时；也是下面两个业务超时的默认值 |
| `BUSINESS_QUEUE_TIMEOUT_SECONDS` | `20` | 业务请求等待连接名额的最长排队时间，超时返回 503 且不回源 |
| `BUSINESS_SOCKET_TIMEOUT_SECONDS` | `20` | 业务连接拿到名额后，单次建连/读/写的 socket 操作超时（与排队预算独立） |
| `BUSINESS_CONNECTION_LIMIT` | `8` | 业务上游连接总上限（建连中+使用中+空闲合并计数） |

## 目录

```
gateway/
  app.py             Flask 路由、网页、转发
  trial.py           单笔试改状态机（确认/回退/晚到隔离）
  config_store.py    SQLite 配置与审计
  forwarding.py      HTTP 转发、探测与业务连接池请求逻辑
  pool.py            有总上限的 keep-alive 业务连接池（名额/排队/回收）
  validation.py      输入校验
  instance_lock.py   单进程锁
  templates/panel.html, static/
mocks/app.py         预置正常/慢/写入断连/不可达上游（带连接编号）
tests/               自测
docker-compose.yml   gateway + 四个预置上游
```

## 已知限制与余项

- **本环境没有 Docker**，`docker compose up --build` 与镜像构建未在本机实测；
  compose 文件经过 YAML 结构校验，但请在有 Docker 的机器上跑一次
  `docker compose up --build`。
- 试改状态在单进程内存中，不支持多副本/多 worker 横向扩展（设计如此，且有
  启动锁保护）。
- 网页没有身份认证，定位为“本地值班台”，不要直接暴露到公网；生产使用应在
  前面加认证/反代。
- 网关按普通反向代理转发，不重写上游返回的 `Location`/HTML 内绝对链接；若
  目标应用本身依赖绝对 URL，需要额外配置。
- 未实现：多用户并发操作锁、试改历史列表（只保留最近审计）、WebSocket 实时
  推送（网页用 2 秒轮询）。
