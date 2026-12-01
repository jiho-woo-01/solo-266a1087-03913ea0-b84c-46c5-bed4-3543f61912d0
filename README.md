# 园区广播转发服务 (Program Forwarder)

两路广播节目（UDP）→ 任意多个旧终端（UDP 单播）。

- **两个本地 UDP 入端口**：每路节目一个，收到的数据报按字节原样（只转发
  payload，不含 IP/UDP 头）转发给所有订阅该节目的终端。
- **FastAPI 控制面**：登记终端的本地 UDP 端口与最短发包间隔，可随时给单个
  终端换台，也可查询/注销终端。
- **每路节目一份 N 条记录的共享缓存**：每路节目的数据报记录只存一份，环形
  缓存最多保留 `N` 条（`N` 沿用环境变量 `MAX_PENDING`，默认 100）；终端数
  再多，节目缓存占用也不会随终端数成倍增长。`GET /programs` 可直接查看各路
  当前占用的缓存记录数。
- **每终端固定大小状态 + 至多一份在途报文**：每个终端只保存订阅节目、发送
  游标、计数、锁/事件与自己的发送任务；发送中的那一个数据报由发送协程单独
  持有。各端按自己的 `interval` 独立发送。
- **溢出丢该端最早的待发包**：缓存淘汰某条旧记录时，若某慢终端尚未领取它，
  就计为该终端的一次 `dropped_overflow`；该终端最终按到达顺序收到其余载荷。
  即使终端正在等待发送间隔，`pending` 与 `dropped_overflow` 也始终准确；
  在途包不计入这两项。
- **终端之间互不阻塞**：每个终端有自己的发送任务与定时器，慢终端只会丢弃
  自己的旧包，其他终端照常收包。
- **换台即时生效、计数累计**：换台不等待积压发包（至多等一个在途 `sendto`
  完成）；换台/新登记后只发本次生效之后收到的所选节目包；换台前的
  `dropped_overflow` 保留在累计值中。
- **docker compose 一键启动**，并附带 `scripts/selftest.py` 做 API+UDP
  端到端自测（快慢端同收、慢端溢出后换台、`/programs` 缓存计数）。

## 快速开始

```bash
docker compose up --build
```

启动后：

| 地址 | 用途 |
| --- | --- |
| `udp://<host>:50001` | 节目 1 入端口 |
| `udp://<host>:50002` | 节目 2 入端口 |
| `http://<host>:8080` | FastAPI 控制面（`/docs` 有交互文档） |

节目入端口、N、监听地址都可用环境变量覆盖（见 `docker-compose.yml`）：

| 变量 | 含义 | 默认 |
| --- | --- | --- |
| `PROGRAM_1_PORT` | 节目 1 的 UDP 端口 | `50001` |
| `PROGRAM_2_PORT` | 节目 2 的 UDP 端口 | `50002` |
| `MAX_PENDING` | 每终端保留的最近待发包数 N | `100` |
| `LISTEN_HOST` | UDP 绑定地址 | `0.0.0.0` |

## API

### 登记 / 更新终端

`POST /terminals`

```json
{
  "id": "terminal-17",
  "port": 41001,
  "interval": 0.005,
  "program": "1",
  "host": "192.168.10.17"
}
```

- `port`：终端的本地 UDP 端口（必填）。
- `interval`：发往该终端的最小间隔，单位秒，`0` 表示不节流（必填）。
- `program`：`"1"` 或 `"2"`，缺省为节目 1。
- `host`：缺省取 HTTP 请求来源地址；跨 NAT 或请求经反向代理时请显式填写。
- 同一 `id` 再次登记视为更新：改端口/间隔、同节目时保留积压；改节目等同换台。

返回终端快照（`pending`、`sent`、`dropped_overflow`、`dropped_stale`、
`failures` 等计数便于排障）。

### 换台（单个终端）

`PUT /terminals/{id}/program`

```json
{ "program": "2" }
```

立即生效：丢弃旧节目积压（不等待发送完成），之后发往该终端的包只会是换台
生效后从新节目收到的包。

### 查看各路缓存占用

`GET /programs` 返回两路节目的实际绑定端口与**每路节目缓存当前占用的
数据报记录数**：

```json
[
  {
    "id": "1",
    "port": 50001,
    "cache_records": 100,
    "cached": 100,
    "pending": 100,
    "max_pending": 100,
    "subscribers": 12
  },
  {
    "id": "2",
    "port": 50002,
    "cache_records": 0,
    "cached": 0,
    "pending": 0,
    "max_pending": 100,
    "subscribers": 0
  }
]
```

- `cache_records` 是该路节目共享环形缓存中当前持有的记录数，恒有
  `0 <= cache_records <= MAX_PENDING`；突发灌包后通常等于 `N`。
- `cached` 与 `pending` 是同一数值的兼容别名（分别对应“缓存记录”与
  “待发记录”两种叫法），便于脚本按任一字段取值。
- `subscribers` 是当前订阅该节目的终端数；缓存占用与终端数无关。

### 其他

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 健康检查（含 `max_pending`） |
| `GET` | `/programs` | 两路节目、实际绑定端口与各路缓存记录数 |
| `GET` | `/terminals` | 所有终端及其积压/统计 |
| `GET` | `/terminals/{id}` | 单个终端 |
| `DELETE` | `/terminals/{id}` | 注销终端 |

## 行为细节

- **两级有界缓存**：每路节目有一个容量 `N = MAX_PENDING` 的共享环形缓存
  （`ProgramCache`），每条数据报记录只存一份 payload；`/programs` 的
  `cache_records` 就是它的当前长度。每个终端只保存固定大小的游标状态
  （下一条待发记录的序号 `cursor_seq`）与计数，外加发送协程持有的至多一份
  在途报文。系统中的节目缓存记录总数与终端数无关，只有每终端一份的在途包。
- **溢出与计数的精确性**：`ingest` 同步执行（不 await），新记录入缓存后若
  超过 N 就淘汰最旧记录；对每个仍未领取该记录的订阅终端
  （`cursor_seq <= 被淘汰序号`）立即给它的 `dropped_overflow` 加一。终端的
  `pending` 是缓存中序号不小于其游标的记录数。发送时先领取并推进游标、再
  `sendto`，所以在途包既不计入 `pending` 也不会被计为溢出。即使终端正按
  `interval` 睡眠等待发送时机，API 快照里的 `pending`/`dropped_overflow`
  依然是当前准确值。
- **丢旧保新与顺序**：慢终端积压超过 N 时，被淘汰的正是它最早的待发包；
  发送循环遇到游标与缓存窗口之间的缺口（旧记录已淘汰并已计数）时直接跳到
  最旧的现存记录，其余载荷严格按到达顺序原样发出。账面上对每个终端、每个
  生效纪元都满足恒等式：
  `dropped_overflow + sent + pending + failures = 本纪元收到的所选节目包数`
  （测试 `ProgramCacheTests` 与 `scripts/selftest.py` 均校验此关系）。
- **节流**：`interval` 只约束发往单个终端的最小间隔（每次发送后睡眠），不
  影响入端口收包与节目缓存更新；各端照原间隔独立发送。
- **登记/换台语义**：新登记或同 id 换节目时，终端游标被置为所选节目缓存的
  尾部序号，因此只可能收到生效之后到达的包；同节目重复 `PUT` 换台也按干净
  起点处理。换台在终端 `send_lock` 内完成游标/订阅切换，而发送任务持有同一
  把锁覆盖实际的 `DatagramTransport.sendto`，所以换台至多等待一个在途报文
  完成即返回；换台返回后不会再有旧节目包发往该终端。终端的累计计数
  （含换台前的 `dropped_overflow`）在换台/重复登记时从不重置。
- **隔离性**：每个终端独立任务、独立游标、独立节流；单个终端发送异常只会
  增加它自己的 `failures`，不影响其他终端或节目缓存。
- **事件循环兼容**：终端发送走 `asyncio.DatagramTransport.sendto`（而非
  `loop.sock_sendto`），在标准库 asyncio 与 uvicorn[standard] 默认的
  uvloop 下都可用；Docker 镜像内的启动方式与本地 `python -m app` 完全一致。
- **不解析内容**：转发只做 payload 原样复制，不重组、不校验、不修改。

## 交付前自测

自动化测试（纯标准库核心 + 真实 UDP/ASGI 端到端，共 29 个用例）：

```bash
python -m unittest discover -s tests -v
```

针对本次需求的实时 API+UDP 自测脚本 `scripts/selftest.py` 会对一个**正在
运行的服务**执行完整场景：登记 fast（interval=0）与 slow（interval=
0.25s）两个真实 UDP 接收端 → 按节拍向节目 1 灌 260 个包（`MAX_PENDING=100`
时）→ 轮询慢端快照，校验 `pending ∈ [0,N]`、`dropped_overflow` 单调且
满足记账恒等式 → 校验快端按序收全流且零失败 → 慢端溢出后 `PUT` 换台到
节目 2 → 灌节目 2 并冲刷旧包，校验慢端只收到新节目包、换台前溢出保留在
累计值中 → 校验 `/programs` 各路 `cache_records ≤ N` 且等于预期 → 校验
快端在慢端换台后仍持续收节目 1。

直接在宿主机运行服务（与容器内同一启动命令）后：

```bash
MAX_PENDING=100 python -m app            # 另一个终端
python scripts/selftest.py --count 260 --count2 80 \
    --gap 0.003 --gap2 0.003 --slow-interval 0.25 --sample-window 2.5
```

使用 Docker Compose 时：

```bash
docker compose up --build
# 脚本在宿主机运行；UDP 入端口已发布，终端接收套接字绑 0.0.0.0，
# 但容器要用 --terminal-host 指定它能到达宿主机的地址（Linux 上通常是
# docker 网桥网关，或在 compose 中加 extra_hosts: host-gateway 后用
# host.docker.internal）：
python scripts/selftest.py --api http://127.0.0.1:8080 \
    --udp-host 127.0.0.1 --terminal-host <宿主网桥地址>
```

本次交付环境内无 Docker 守护进程且禁止用户命名空间，无法在沙箱中实际执行
`docker compose up`；已用 Compose v2 CLI `docker compose config` 校验
编排文件，并以容器相同的 `python -m app`（uvicorn+uvloop、相同端口与环境
变量）完成上述 31/31 项实时检查。

## 本地开发与测试

核心转发引擎只依赖标准库，可直接测试：

```bash
python -m unittest discover -s tests -v
```

装了 FastAPI 后，`tests/test_api.py` 会用真实 UDP 套接字验证 HTTP 登记 →
入端口收包 → 终端收包 → 换台 的完整链路（未安装时自动跳过）。

手动联调：

```bash
python -m app                      # 需要 fastapi/uvicorn
python scripts/terminal.py --id t1 --port 41001 --program 1
python scripts/feed.py --program 1 --count 50 --gap 0.01
```

`scripts/terminal.py` 在终端侧绑定 UDP 端口、通过 API 登记，回车即可换台；
`scripts/feed.py` 向入端口灌包。

## 结构

```
app/
  config.py      # 环境变量 → Settings（节目、N、监听地址）
  forwarder.py   # UDP 引擎：入端口、每路 N 条共享缓存、终端游标/发送任务、换台
  main.py        # FastAPI 路由与校验（/programs 缓存计数等）
  __main__.py    # 启动入口（uvicorn + UDP 引擎）
scripts/
  terminal.py    # 终端模拟器（绑定 UDP、API 登记、回车换台）
  feed.py        # 入端口灌包工具
  selftest.py    # 对运行中的服务做 API+UDP 完整场景自测（快慢端/溢出/换台）
tests/
  test_forwarder.py  # 引擎单元/集成测试（纯标准库，含缓存与记账恒等式）
  test_api.py        # FastAPI ASGI + 真实 UDP 端到端测试
```
