# 交付报告：修复 `/setup` 成组更新（BGP 双邻居 IPv4 收包地址对调 / 整组退回 / 切换在途探测）

日期：2026-12-02　分支：`main`（工作区改动，未提交——未收到提交指令）

## 1. 问题与复现（修复前）

工作区代码与基线提交 `d2df2e3` 完全一致，基线测试 `29 passed`。用
FastAPI TestClient 复现了工单描述的两个缺陷：

1. **地址对调报“地址占用”**：已配置 `primary=127.0.0.1`、`backup=127.0.0.2`，
   一次 `POST /setup` 提交互换地址（primary→`.2`、backup→`.1`）。旧实现顺序调用
   两次 `Drill.upsert_neighbour`，第一次更新 primary 时，目标地址 `.2` 仍被
   backup 占用 → `409 address 127.0.0.2 is already used by another neighbour`，
   对调永远无法通过 `/setup` 完成。
2. **同地址误填 + 降优先级导致部分提交**：两边都填同一个空闲地址
   `127.0.0.9`，同时把 primary 优先级 100→10。第一次 upsert 成功改写
   primary（地址 `.9`、优先级 `10`），第二次 upsert 才因 `.9` 被 primary 占用而
   返回 `409`。结果接口报错，但 `GET /neighbours` 显示 primary 的地址和优先级
   **已经被改掉**；模型配置与 UDP 网络的 `name→address` 映射也发生偏离。

另外，旧 `/probe` 的“选路→`network.send`（内部解析当前端点并等待回执）”之间
没有任何配置代次约束；回执归属直接取接收端点当前的 `ep.name`，地址切换后
存在按新归属记错实收的风险。

## 2. 修复内容

### 2.1 `app/drill.py` —— 模型层原子成组

- 新增 `NeighbourSpec`（`name/address/priority/primary/grace_seconds`，
  缺省字段表示“保留现值”）与 `GroupSetupError`（`status_code=503`，
  用于“模型已提交但 UDP 端点启动失败”的整组失败）。
- `Drill` 新增单调递增的 `config_version`，任何成功的单条 upsert 或成组提交
  都 +1，并出现在 `GET /state` 与 `/probe` 响应里。
- 新增 **`Drill.setup_group(specs)`**：
  - 先对整组做全部校验（名称非空且组内不重名、IPv4 合法、priority 为整数且
    非 bool、grace ≥ 0），任何失败都在**首次写入前**抛出
    `BadRequest(400)`/`Conflict(409)`；
  - 省略字段按当前配置解析（新建邻居必须给地址）；
  - 地址唯一性按**投影后的最终表**判定：组外邻居保留其地址参与占用表；组内
    两家不预置旧占用，因此**互换地址是合法终态**；两家最终地址相同（含都填
    同一空闲地址）会在第二个成员处触发 `Conflict`；与组外邻居撞地址同样
    `409`；primary 唯一性按投影表校验；
  - 校验全部通过后才提交：对已存在的 `Neighbour` **就地更新**四个配置字段，
    因此 `routes`（已学路由）、`session` 代次、`restarting/grace_deadline`、
    统计全部保留；新名字才创建对象；写入每条 `config` 事件和一条
    `setup-group` 汇总事件；`config_version += 1`。
- 新增 `group_config_snapshot(names)` 与 `restore_group_config(snapshot)`：
  只快照/恢复四个配置字段（路由与会话本就不受成组更新影响），供传输层失败时
  补偿；恢复后写 `config-rollback` 事件并递增版本。

### 2.2 `app/probe.py` —— 端点代次、drain、发包时归属

- 端点注册表从“按地址键控”改为**按邻居名键控**（`self.endpoints: Dict[name, Endpoint]`），
  每个 `Endpoint` 带 `generation`。`register(name, address)`：
  - 同地址且旧端点存活 → 幂等返回；
  - 地址变化 → 先启动新代次端点（bind 自己的地址或 loopback 回退，端口为
    临时端口，互换时两家新端点绑定同一 IP 的不同端口，互不冲突），成功后才
    切换 `endpoints[name]`；旧代次移入 `drained`，由**单一回收线程**按
    `drain_seconds`（默认 1s）到期 `request_stop()`，避免每代一个回收线程
    （在容器 `pids.max=256` 下做过线程增长压测并修正）；
  - 启动失败（bind `OSError` 或线程资源耗尽 `RuntimeError`）→ 关闭已绑 socket、
    记录 `errors`、返回 `None`，**不替换**仍在服务的旧端点。
- 实收归属锚定发包时刻：`dispatch()` 时建立 `_PendingProbe(probe_id, neighbour=选中邻居名,
  event, target, started)`；接收回调 `_on_receipt` 优先用 pending 里的
  **发包时邻居**写 `received_by`，并新增 `attribution="send-time neighbour"`、
  `receiving_endpoint`、`receiving_generation`、`bind_address` 等证据字段。
  即使包在切换后才由旧代次 socket 收到，归属仍是发包时的邻居。
- 把 `send()` 拆成 **`dispatch()`（解析当前端点→登记 pending→sendto）** 与
  **`wait_for_receipt()`（等事件/超时→取回执）**，`send()` 保留为两者的便捷
  组合（原有调用方与测试不受影响）。切换不清空 `_pending/_received`，已发
  的包继续等回执。
- `Endpoint.start` 失败时关闭 socket 再抛出；`stop()` 拆出 `request_stop()`，
  `UdpProbeNetwork.stop()` 先对全部当前/drain 端点统一 signal+close（并行
  收尾）再 join，压测下 teardown 从 ~6s 降到 0.2s。
- `status()`/`recent_receipts()` 输出增加 `generation`、`draining_endpoints`、
  回执的归属字段；响应形状保持向后兼容。

### 2.3 `app/main.py` —— `/setup` 成组事务与同配置选路投递

- `DrillApp` 新增 `config_lock = threading.RLock()` 与
  **`setup_group(specs)`** 事务编排：
  1. 对两个名字取配置快照；
  2. `drill.setup_group(specs)` —— 校验失败直接抛 `DrillError`（模型零改动）；
  3. 网络启用时按提交后的两家地址逐个 `network.register`；任一返回 `None`
     或抛异常 → `_rollback_setup_group()`：`drill.restore_group_config` 恢复
     模型，并对每个旧地址重新 `register`（幂等/rebind 补偿），然后抛
     `GroupSetupError`（HTTP **503**，detail 说明整组退回）。
- `POST /setup` 改用该事务，仍由 wrapper 键强制 primary/secondary 角色
  （与既有契约一致），响应在 `primary/secondary` 之外增加 `group`
  （`atomic:true`、`config_version`、`address_swap_supported:true` 与说明）。
- `POST /neighbours` 单条 upsert 的“模型写入 + 端点注册”也纳入
  `config_lock`（其“注册失败只记 errors、返回 200”的原有宽松行为不变）。
- `POST /probe` 改为在 `config_lock` 内完成 `plan_probe`（选路快照）+
  `network.dispatch`，锁外 `wait_for_receipt`；并捕获本请求的 network 引用。
  这样：选路与投递目标属于同一份已提交配置（`/setup`、`/neighbours`、
  `/reset` 与 probe 的 dispatch 互斥），而回执等待期间允许切换发生、在途包
  不受影响。响应新增 `config_version` 与 `attribution`，其余字段不变。
- 更新 FastAPI 应用描述（即 `/docs` 首页说明），写明原子成组、可对调、失败
  整组退回与在途归属语义；接口 summary 同步更新，`/docs` 与 `/openapi.json`
  正常。
- `DrillApp.reset()` 在锁内停旧网络、换新网络与新 Drill。

### 2.4 测试与演示脚本（新增）

- `tests/test_setup_group.py`（**新增 15 个测试，全部通过**）：
  - 模型层：对调原子性且保留同对象/路由/session(含 restart 后 v2)/GR 状态；
    同空闲地址+降优先级被 `Conflict` 拒绝且快照级零变化、版本不增；
    参数化非法 IP/非法 priority/重名/负 grace 全部零改动；与组外第三邻居地址
    冲突拒绝；快照恢复往返。
  - HTTP + 真实 loopback UDP：`/setup` 对调端到端（地址、session、
    route_count、priority、两端探针打到新地址且 `received_neighbour` 正确、
    保留旧 next_hop 时 `next_hop_matches_receiver=false`、health 端点集合、
    回执归属）；工单原场景（同 `.9` + 优先级 10）返回 409 且状态/端点/转发
    全不变；非法组 400 零改动；**注入故障网络**（backup 注册到 `.1` 时返回
    None）验证 503 + 模型/端点回滚 + 回滚后两家探针仍真实实收；
    **闸门式网络**确定性制造“包已到旧端点、回执被挂起”，期间执行对调，
    断言发送线程继续等待、放行后 `received_by=="primary"`（发包时归属）、
    回执记录 `attribution=="send-time neighbour"`、切换后新探针走新地址；
    有界并发对调+探针压测（2s、~700 次发送）零错配；
    另含“全新组首个 `/setup` 时 backup 端点启动失败”用例：503 后两个新建
    邻居与已启动的 primary 端点都被补偿清除（新增 `UdpProbeNetwork.unregister`），
    服务仍可单建 primary、宣告路由并真实转发。
- `scripts/rehearse_swap.py`（**新增，stdlib only，328 行**）：对运行中的
  服务按 `/docs` 操作顺序跑三幕现场演示并打印 PASS/FAIL：
  1. 基线双邻居+4 条路由（含同前缀优先级 tie）；
  2. 一次 `/setup` 对调，逐项核对地址/会话/路由数/优先级/新地址投递/归属；
  3. 同空闲地址+降优先级 → 409 且全部不变、转发可用；非法 IP → 400；
  4. 3 秒内 3 个探测线程与每 0.25s 一轮的对调并发（实测 12 轮、390 探针），
     断言每个探针 `selected_neighbour == received_neighbour`、无未发送/超时，
     并按 `probe_id` 与 `/receipts` 交叉核对 80 条全部一致。
- `README.md`：新增“`/setup` 成组更新：地址对调与整组退回”章节（含 /docs
  操作与脚本命令、语义说明），更新实测命令与结果、已知限制/待补项。
- 未改 `docker-compose.yml`、`Dockerfile`、`requirements*.txt`（无需变更）。

## 3. 实测结果

环境：容器内 Python 3.11.2；用 get-pip 引导的干净 venv
（`/home/node/drill-venv`）安装 `requirements.txt` + `requirements-dev.txt`
固定版本（fastapi 0.115.6 / uvicorn 0.32.1 / pydantic 2.x / pytest 8.3.4 /
httpx 0.28.1）。本容器**无 docker 二进制、无 docker.sock**，cgroup
`pids.max=256`。

| 验证项 | 命令 | 结果 |
| --- | --- | --- |
| 全量测试（修复前基线） | `pytest -q` | `29 passed` |
| 全量测试（修复后最终树） | `pytest -q` | **`44 passed`**（原 29 + 新增 15），约 6.4s，无新增警告（仅 starlette DeprecationWarning）；开发中曾连跑多次 |
| 原 BGP GR 全流程回归（真实 uvicorn，容器同 CMD） | `python scripts/rehearse.py http://127.0.0.1:8000` | **All rehearsal checks passed**（37 项 PASS，含重启/stale/旧会话忽略/EoR/过期/UDP 归属）；最终树重启服务后复跑通过，服务日志 463×200、无 5xx/Traceback |
| 对调+整组退回+在途演示（真实 uvicorn） | `python scripts/rehearse_swap.py` | **All swap/rollback/in-flight demo checks passed**（29 项 PASS / 0 FAIL）；多轮重复运行均通过；最终服务日志仅含负例预期的 1×400、1×409 |
| UDP 端点失败整组退回（注入故障，TestClient+真实 UDP） | `pytest tests/test_setup_group.py::test_http_udp_endpoint_failure_rolls_back_group_and_keeps_forwarding` | PASS：`503`，配置恢复为 P@`.1`/B@`.2`、端点集合恢复，回滚后两家探针均 `received=True` |
| 在途探测发包时归属（闸门确定性测试） | `pytest ...::test_inflight_probe_keeps_waiting_and_is_attributed_at_send_time` | PASS：挂起期间对调，发送不中断；放行后 `received_by=primary`、`attribution=send-time neighbour` |
| 线程化 TestClient 并发 | 临时脚本（3s，1429 探针 + 对调线程） | `probes=1429 bad=0`，无死锁 |
| 静态/编译检查 | `yaml.safe_load(docker-compose.yml)`、Dockerfile 指令核对、`compileall app scripts tests` | 全部 OK；`GET /docs`、`/openapi.json`、`/health` 均 200 |

关键实测输出摘录（`scripts/rehearse_swap.py` 首轮）：

```
[PASS] swap /setup returns 200 (no address-occupied error): HTTP 200
[PASS] addresses exchanged: primary=127.0.0.2 backup=127.0.0.1
[PASS] sessions retained across swap: sessions={'primary': 1, 'backup': 1}
[PASS] learned routes retained per neighbour: route_counts={'primary': 2, 'backup': 2}
[PASS] primary route probes to primary's NEW address 127.0.0.2:
       target=127.0.0.2:55922 recv=primary attrib=send-time neighbour
[PASS] group with duplicate address is rejected: HTTP 409
       detail=address 127.0.0.9 is already used by neighbour 'primary' ...
[PASS] after rejection: primary priority cut did NOT take effect: prios=(100,50)
[PASS] 12 swap rounds raced 390 probes: swap_rounds=12 probes=390
       config_versions_seen=[2..14]
[PASS] every in-flight/racing probe received and attributed to its selected neighbour:
       mismatches=0 not_sent=0
[PASS] receipt log agrees with send-time neighbour for racing probes:
       cross_checked=80 mismatched=0
All swap/rollback/in-flight demo checks passed.
```

修复前同一脚本场景的对照（修复前临时复现）：对调 `409 address 127.0.0.2 is
already used`；同 `.9`+降优先级返回 `409` 但随后查询为
`primary 127.0.0.9 prio 10`（部分提交）。

服务当前以与镜像相同的命令运行在 `http://127.0.0.1:8000`（后台 uvicorn），
`/docs` 可直接点开 `/setup`、`/probe` 体验。

## 4. 待补项 / 风险

1. **Docker Compose 未在本环境实际运行**：该交付容器没有 docker/compose 运行时
   与 daemon socket（基线 README 也记录了同样限制）。已完成 compose YAML 解析、
   Dockerfile 指令核对，并用 `requirements.txt` 固定依赖在 venv 中按镜像
   `CMD` 的同一条 uvicorn 命令实跑全部验证。请在有 Docker 的机器执行
   `docker compose up --build`，确认构建与 healthcheck（compose 内 healthcheck
   用 `python` 访问 `/health`）。
2. **评分用隐藏测试不在工作区**：本次新增的 15 个测试是回归保障；若评分套件
   另加测试文件，会与现有 43 个测试一起收集运行。新 API 行为均通过公开 HTTP
   契约与既有模块接缝（`DrillApp(drill=, network=)`、`network.register/send`）
   实现，未删除任何既有接口字段；原有 29 个测试零修改全绿。
3. **UDP 启动失败的现场 Compose 演示**：标准镜像对任意合法 IPv4 都能绑定
   （非本机地址自动回退 loopback），所以 `rehearse_swap.py` 现场只演示“校验
   失败整组退回”；端点启动失败路径由注入故障的 pytest 确定性覆盖。若希望在
   Compose/`/docs` 现场演示该路径，可后续加一个默认关闭的故障注入环境变量
   （如 `SETUP_UDP_FAIL_ON`）或故障 sidecar，本次未在生产代码中加入测试钩子。
4. **地址对调后路由 `next_hop` 不重写**：与既有
   `test_probe_follows_neighbour_after_address_change` 的产品语义一致——
   投递跟随邻居当前配置地址，路由旧 next-hop 通过
   `next_hop_matches_receiver=false` 透明暴露。若业务上希望对调时把该邻居
   路由的 next-hop 一并改写为新地址（或触发重新宣告），需要再定策略。
5. **并发范围**：配置组与 probe 的选路→dispatch 已由 `config_lock` 串行化；
   `/announce`、`/withdraw` 等路由消息仍只走模型自身锁、不参与该锁（README
   已记录），极端交错下的路由更新时序属演练模型既有可接受范围。
6. **高速切换的线程预算**：每次地址变更产生一个端点代次线程，旧代次 drain
   1s 后由单回收线程关闭；秒级人工/脚本节奏无压力，毫秒级无限切换会受容器
   PID 上限约束（已把线程创建失败归入端点启动失败→整组退回）。
7. **Git 状态**：工作区保留归档后的特殊索引状态（HEAD 中文件在索引里为删除、
   工作区为新文件），本次按要求只改工作区、**未创建提交**；如需提交，建议
   先 `git add -A` 再按仓库惯例提交（提交信息需带
   `Co-Authored-By: Claude Code <noreply@anthropic.com>`）。
