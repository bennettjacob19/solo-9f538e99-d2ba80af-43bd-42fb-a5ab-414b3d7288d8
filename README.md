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

> 本交付环境里没有 Docker/Compose 运行时（没有 `docker` 可执行文件、
> 没有 `/var/run/docker.sock`），因此 Compose 没能在这里实际跑起来。镜像
> 构建所用的固定依赖（`requirements.txt`）已在本地干净 venv 中安装并跑通
> 全部测试；`docker-compose.yml` 已做 YAML 语法校验。首次在有 Docker 的
> 机器上运行时请留意构建日志。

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

其余观测接口：`GET /state`（邻居/路由/stats/事件流）、`GET /events`、
`GET /receipts`（UDP 端点实收记录）、`GET /health`、`POST /reset`。

## 交付前实测

```bash
.venv/bin/python -m pytest -q          # 29 passed
.venv/bin/python scripts/rehearse.py   # 对运行中的服务跑完整演练，全部 PASS
```

`scripts/rehearse.py` 在运行中的服务上覆盖：基线最长前缀选路、同前缀优先级、
重启后暂留路由继续转发、新会话重宣立即生效、旧会话消息被忽略、活动会话撤回
后按最长前缀回退、无路由时报“未发送”、宽限期到 / End-of-RIB 的一次性清理、
刷新过的路由在 End-of-RIB 后仍然保留、清理期间备用邻居更新照常生效，
以及 UDP 实收端点归属。

## 已知限制 / 待补项

- **Compose 未实测**：见上文，环境无 Docker。
- **只支持 IPv4**：前缀与目的地都按 IPv4 校验；没有 IPv6、没有真实 BGP 报文
  （不是 BGP 协议栈，只是行为级模型，便于演示与测试）。
- **next_hop 与实际收包地址**：真正收发依赖能绑定到本地地址。用回环地址
  （`127.0.0.x`）时是真实 next-hop 投递；用非本机地址时退回回环端点，
  响应里的 `udp_mode="loopback endpoint"`、`next_hop_matches_receiver=false`
  会明确标出，不能当成真实链路证据。
- **重启只针对主邻居**：`/restart` 对非主邻居返回 400；同一时刻只允许一次宽限期。
- **新会话更新“立即生效”不校验 BGP 语法**：announce/withdraw 只带代次，不带
  path-attribute；优先级由邻居配置决定，不来自路由属性。
- **并发**：模型内部有锁，但同一请求内的“选路→发包”不是原子的，极端并发下
  选路与发包瞬间的拓扑变化可能不一致（演练场景可接受）。
