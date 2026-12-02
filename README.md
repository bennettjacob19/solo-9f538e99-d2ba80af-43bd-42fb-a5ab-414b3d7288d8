# BGP 平滑重启（Graceful Restart）双邻居转发演练

一个用 FastAPI 做的双邻居 IPv4 演练服务：验证主 BGP 邻居在平滑重启期间，
本机转发面还能不能继续转发、暂留（stale）路由如何参与选路、End-of-RIB /
宽限到期时怎么清理，以及探测包实际落到了哪个邻居。

## 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
```

服务监听 `http://localhost:8000`，交互式文档在 <http://localhost:8000/docs>。

> 本交付环境里仍然没有 Docker/Compose 运行时（没有 `docker` 可执行文件、
> 没有 `/var/run/docker.sock`、容器 cgroup 的 PID 上限为 256），因此
> `docker compose up --build` 没能在这里实际拉起；`docker-compose.yml`
> 已做 YAML 解析校验，Dockerfile 关键指令已核对。镜像依赖固定在
> `requirements.txt`，已在干净 venv（Python 3.11）中安装，并按容器
> `CMD` 的同一条命令 `uvicorn app.main:app --host 0.0.0.0 --port 8000`
> 实际启动服务、跑完全部测试与两套演练脚本（见“交付前实测”）。首次在有
> Docker 的机器上运行时请留意构建日志。

### 本地直接跑

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## 演练流程（全部可在 `/docs` 里点出来）

1. **录入邻居**：`POST /setup` 一次设置主/备两家；或用 `POST /neighbours` 分别录入。
   字段：`name`、`address`、`priority`（同前缀时优先级高者胜）、`primary`、
   `grace_seconds`。
   - 为了让“实收邻居”是真实证据，两家邻居地址必须不同。
   - 地址若用 `127.0.0.1` / `127.0.0.2` 这类本机回环地址，探测包会真正发往
     该 next hop 地址并被该邻居端点收下；用诸如 `10.0.0.1` 的地址时没有本地
     路由，退回回环端点并在响应的 `udp_mode` 里写明（见“已知限制”）。
2. **录入前缀**：`POST /neighbours/{name}/announce`，body `{"prefix": "...", "next_hop": "..."}`。
3. **模拟主邻居重启**：`POST /neighbours/{name}/restart?grace_seconds=30`。
   主邻居原有路由全部变成暂留（stale），继续参与选路；会话代次 +1。
4. 期间：
   - `POST /neighbours/{name}/announce` 在当前会话上重宣：立即生效（暂留路由变刷新）。
   - 带旧会话代次（`session` 字段）的 announce / withdraw / end-of-rib：**被忽略**
     （响应 `applied=false`，计数 +1），不影响任何表项。
   - `POST /neighbours/{name}/withdraw` 在当前会话撤回。
   - `POST /neighbours/{name}/end-of-rib`：本轮仍未刷新的暂留路由**一次性全部退出选路**。
   - `POST /clock/advance`：推进演练时钟，宽限到期同样一次性清理未刷新暂留路由。
5. **探测**：`POST /probe`，body `{"destination": "10.10.4.5"}`。
   按最长前缀匹配，同前缀按邻居优先级；选不出路由则返回 `sent=false, reason="no route"`。
   有路由时经本地 UDP 真实发包，返回：
   `selected_neighbour`、`next_hop`、`used_stale_route`、`received_neighbour`
   （端点实际收到者）、`udp_mode` 等。

其余观测接口：`GET /state`（邻居/路由/stats/事件流，含 `config_version`）、
`GET /events`、`GET /receipts`（UDP 端点实收记录，含 `received_by`、
`attribution`、`receiving_endpoint`）、`GET /health`、`POST /reset`。

## `/setup` 成组更新：地址对调与整组退回

`POST /setup` 现在把 primary/secondary 当作**一个事务组**处理（修复了旧实现
顺序调用两次 `upsert_neighbour` 导致的两类问题）：

- **地址对调**：一次 `/setup` 里把两家地址互换（如 primary `127.0.0.1`→
  `127.0.0.2`、backup `127.0.0.2`→`127.0.0.1`）是合法的最终状态，不再报
  “address already used”。校验基于**投影后的最终表**：组内两家可以互相占用
  对方的旧地址；但两家最终地址相同（“误填成同一个空闲地址”）、地址非法、
  优先级非法、重名、与组外邻居地址冲突等，都会在**任何写入之前**返回
  `400/409`，优先级等字段原样保留。
- **路由与会话保留**：组更新就地修改既有 `Neighbour` 对象，`routes`、
  `session` 代次、restart/grace 状态与统计都不动；响应里的
  `route_count`/`session` 可直接核对。
- **探测跟随新地址**：选路（最长前缀 + 优先级）与 UDP 投递在同一把应用级
  配置锁内按同一份配置完成；探测发往选中邻居**当前**端点的新地址
  （响应 `udp_target` 即实际目标）。保留路由里的旧 `next_hop` 不会被改写，
  若与新收包地址不一致，`udp.next_hop_matches_receiver=false` 会明确标出。
- **端点启动失败整组退回**：模型组提交后逐个对账 UDP 端点（复用
  `register(name, address)` 接缝）。任一端点启动失败（返回 `None` 或抛错）
  时，`/setup` 返回 `503`，模型按提交前快照恢复四个配置字段，并把旧地址
  重新 `register` 回来；旧端点在失败路径上从未被替换，因此原配置与转发路径
  立即可用。校验失败则根本不会进入提交/端点阶段。
- **切换中的在途探测**：`/probe` 只在“选路 + dispatch”期间持有配置锁，
  发出数据报后释放锁再等回执；每次发送都登记
  `probe_id -> 发包时邻居归属`，端点实收时按**发包时归属**记
  `received_by`/`attribution="send-time neighbour"`。地址变更会为邻居名建立
  新的端点代次，旧代次 socket 进入 drain（默认保留 `drain_seconds=1s`，
  由单一回收线程到期关闭），已发出的包仍能被旧代次收下并完成回执等待，不会
  因切换被取消或改记到新地址的现属邻居。

在 `/docs` 里按上面的字段点 “Try it out” 即可复现；也可以直接跑现成的
无第三方依赖演示脚本（对运行中的服务）：

```bash
docker compose up --build          # 或 .venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
python3 scripts/rehearse_swap.py   # 地址对调 + 同地址/降优先级整组拒绝 + 3 秒并发切换在途探测
python3 scripts/rehearse.py        # 原 BGP GR 全流程回归（29 项检查）
```

`scripts/rehearse_swap.py` 的检查覆盖：对调成功且会话/路由/优先级保留、
探测打到各自新地址且实收归属正确；同一空闲地址 + 主优先级 100→10 被
`409` 拒绝且状态/端点/转发不变；非法 IP `400`；12 轮对调与约 390 个并发
探测竞争时 `selected_neighbour == received_neighbour` 全部成立、回执日志
按 probe_id 交叉核对零错配。UDP 端点启动失败的整组退回由
`tests/test_setup_group.py::test_http_udp_endpoint_failure_rolls_back_group_and_keeps_forwarding`
用注入的故障网络确定性覆盖。

## 交付前实测

```bash
.venv/bin/python -m pytest -q          # 44 passed（原 29 + 新增 15）
.venv/bin/python scripts/rehearse.py    # 对运行中的服务跑完整 GR 演练，全部 PASS（37 项检查）
.venv/bin/python scripts/rehearse_swap.py  # 对运行中的服务跑对调/退回/在途演示，全部 PASS（29 项检查）
```

`scripts/rehearse.py` 在运行中的服务上覆盖：基线最长前缀选路、同前缀优先级、
重启后暂留路由继续转发、新会话重宣立即生效、旧会话消息被忽略、活动会话撤回
后按最长前缀回退、无路由时报“未发送”、宽限期到 / End-of-RIB 的一次性清理、
刷新过的路由在 End-of-RIB 后仍然保留、清理期间备用邻居更新照常生效，
以及 UDP 实收端点归属。

## 已知限制 / 待补项

- **Compose 未在本环境实测**：交付容器内没有 docker/compose 运行时与
  daemon socket（且 cgroup `pids.max=256`），`docker compose up --build`
  未能实际执行；已做 YAML/Dockerfile 静态校验，并用镜像内相同的 uvicorn
  命令在干净 venv 中起服务跑通全部测试与两套演练。请在有 Docker 的机器上
  首次执行 `docker compose up --build` 并核对构建/健康检查日志。
- **只支持 IPv4**：前缀与目的地都按 IPv4 校验；没有 IPv6、没有真实 BGP 报文
  （不是 BGP 协议栈，只是行为级模型，便于演示与测试）。
- **next_hop 与实际收包地址**：真正收发依赖能绑定到本地地址。用回环地址
  （`127.0.0.x`，整段 lo 可用）时是真实 next-hop 投递；用非本机地址时退回
  回环端点，响应里的 `udp_mode="loopback endpoint"`、
  `next_hop_matches_receiver=false` 会明确标出，不能当成真实链路证据。
  地址对调后保留路由的旧 `next_hop` 同样不会被改写，投递目标以邻居当前
  配置地址（端点）为准， mismatch 由上述字段暴露。
- **重启只针对主邻居**：`/restart` 对非主邻居返回 400；同一时刻只允许一次宽限期。
- **新会话更新“立即生效”不校验 BGP 语法**：announce/withdraw 只带代次，不带
  path-attribute；优先级由邻居配置决定，不来自路由属性。
- **并发边界**：模型内部有锁；`/setup` 组提交与 `/probe` 的“选路→dispatch”
  由 `DrillApp.config_lock` 串行化，保证同一份配置选路和投递；回执等待在锁外。
  但 `/announce`、`/withdraw` 等路由消息不参与该配置锁，极端并发下路由更新与
  切换的交错仍可能有演练级语义差异（不影响本次修复的组原子性与在途归属）。
- **高速切换的资源开销**：每次地址变更都会新建 UDP 端点代次并保留旧代次
  drain `drain_seconds`（默认 1s，单一回收线程）。人工/脚本节奏（秒级）下
  无压力；若以毫秒级无限循环切换，端点线程数会增长并受容器 PID 上限约束
  （`register` 已把线程创建失败归为端点启动失败并触发整组退回）。演示脚本
  采用 0.25s 一轮的节奏。
- **UDP 端点启动失败的端到端演示**：标准镜像里任意合法 IPv4 都能绑定成功
  （非本机地址自动退回 loopback），所以 `scripts/rehearse_swap.py` 只现场
  演示“校验失败整组退回”；“端点启动失败整组退回 + 转发继续”由
  `tests/test_setup_group.py` 的注入故障网络确定性覆盖（可作为在 Compose
  环境里加故障注入 sidecar/测试的起点）。
