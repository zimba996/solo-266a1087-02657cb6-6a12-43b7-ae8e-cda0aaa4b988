# 网关日志按站点汇总 —— Map/Shuffle 本地恢复演练

用 FastAPI 实现的分布式 Map/Reduce 恢复演练：网关日志按站点名切片后提交到
Map 节点，Map 端按归并分区产出 Shuffle 分片，归并端拉取分片并按站点汇总请求数。
重点演练 **Map 节点掉线后，仅对缺失分片按原日志切片补算** 的恢复语义。

## 角色与组件

| 组件 | 职责 |
| --- | --- |
| `coordinator`（归并端） | 作业编排、分片槽位清单、触发 Map/Commit、拉取分片、掉线检测、补算调度、按站点汇总 |
| `mapnode1..3`（Map 节点） | 持有日志切片，计算并提交 Shuffle 分片；可被置为掉线；可作废旧尝试 |

同一镜像通过环境变量 `ROLE=coordinator|mapnode` 切换角色。节点间通过 HTTP 通信，
另有单进程模式（`app.inprocess`）用 `InProcessGateway` 直接方法调用，语义与
HTTP 部署完全一致，方便本地测试与演示。

### 关键语义（对应演练要求）

1. **计算与提交分开**：`/map` 只计算产出分片，`/commit` 后分片才可被拉取；未计算先提交返回 `409`。
2. **掉线不可读**：节点 `offline` 后所有接口返回 `503`，其本地 Shuffle 分片无法读取。
3. **已拉分片永久保留**：归并端为每个 `(slice, partition)` 维护槽位，`published` 状态的分片不会因节点掉线/重算而丢失或被覆盖。
4. **最小化补算**：恢复时只把 **归并端仍缺且原节点无法交付** 的分片交给其他节点；严格按 **原日志切片** 重算（新 `attempt`，attempt 编号递增）。
5. **作废尝试不可发布**：旧 `attempt` 一律作废；节点侧迟到的 `map/commit/fetch` 返回 `410 Gone`，归并端入口再次校验 attempt，stale 分片拒收（双重防御）。节点掉线期间错过的作废通知会在其恢复上线时补发。
6. **同片重报只计一次**：已发布槽位重复拉取返回 `deduplicated=true`，计数不翻倍。
7. **分区查询**：已齐片分区照常返回按站点合并的汇总；未齐分区如实列出缺失分片；`pending-recompute` 列出待补算分片。
8. **站点分区稳定**：`partition = md5(site) mod N`，同一站点的日志永远落入同一分区。
9. **批量取片（pull-all）**：归并端只请求受理时仍缺的 Shuffle 分片，按当前供片
   节点分组，**一次 `/pull-all` 对每个供片节点最多发一次批量取片请求**；各节点
   请求并发执行且 I/O 期间不持锁，慢节点未回包时其他节点先返回的分片立即可见。
   同批中未提交/已作废的分片单项报错，其余可读分片照常返回；归并端逐片核对当前
   供片节点与尝试号，两者都匹配的缺片才计入汇总，旧分片单项拒收不影响其他匹配项。
   节点超时留下的缺片保留为缺失，可在下次 `/pull-all` 继续拉取；响应沿用逐片格式。

## 目录结构

```
app/
  models.py          # 请求/响应模型、分区哈希、状态常量
  errors.py          # 领域异常（404/409/410/503）
  mapnode.py         # Map 节点纯逻辑（计算、提交、作废、掉线）
  coordinator.py     # 归并端纯逻辑（槽位、恢复、补算、汇总）
  gateway.py         # InProcessGateway / HttpGateway
  routers/           # FastAPI 路由
  main.py            # 角色应用工厂（docker 镜像入口）
  inprocess.py       # 单进程装配（测试/无 docker 演练）
tests/               # pytest 端到端测试（22 个）
demo/drill.py        # 完整恢复演练剧本
docker-compose.yml   # coordinator + 3 个 mapnode（带健康检查与启动依赖）
```

## 方式一：Docker Compose 启动

```bash
docker compose up -d --build
# 交互式文档
open http://localhost:8000/docs
# 对接真实 HTTP 服务跑演练剧本
python demo/drill.py --base-url http://localhost:8000
```

compose 为每个 Map 节点配置了 `/health` 健康检查，coordinator 通过
`service_healthy` 条件等待三个节点就绪后再启动；批量取片的 HTTP 超时由
coordinator 的 `GATEWAY_TIMEOUT`（秒，默认 5）控制，超时节点的缺片保留为
缺失，可在下次 `/pull-all` 继续拉取。

停止：`docker compose down`

## 方式二：单进程本地运行（无需 Docker）

```bash
pip install -r requirements.txt
# 直接跑演练剧本（内置 TestClient，协调者与 3 个节点同进程）
python demo/drill.py
# 或启动单进程 HTTP 服务
uvicorn app.inprocess:app --reload
```

## 方式三：运行测试

```bash
pip install -r requirements.txt pytest
pytest -q
```

## API 一览（归并端，前缀 `/api/v1`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/jobs` | 提交作业：带站点名的日志切片 + 归并分区数，切片可指定 Map 节点 |
| POST | `/jobs/{id}/map` | 触发 Map 计算（body 可带 `node_id` 指定节点，不带则全量） |
| POST | `/jobs/{id}/commit` | 触发分片提交（计算/提交分开，同样可指定节点） |
| POST | `/jobs/{id}/shards/{slice}/{partition}/pull` | 拉取分片（已持有则幂等去重） |
| POST | `/jobs/{id}/pull-all` | 批量尽力拉取全部缺失分片：每供片节点至多一次请求，逐片回报结果 |
| POST | `/nodes/{node}/fault` | 模拟节点掉线/恢复 `{"online": false|true}` |
| GET  | `/jobs/{id}/pending-recompute` | 列出待补算分片（仍缺 + 原节点无法交付） |
| POST | `/jobs/{id}/recover` | 触发恢复：按原切片在健康节点补算缺失分片并拉回 |
| POST | `/jobs/{id}/slices/{slice}/reassign` | 显式指定接管节点补算某切片 |
| GET  | `/jobs/{id}/partitions` | 全部分区汇总（齐片分区返回站点计数，未齐列缺失） |
| GET  | `/jobs/{id}/partitions/{p}` | 单个分区结果 |
| GET  | `/jobs/{id}` | 作业总览：各槽位状态、attempt、服务节点 |

Map 节点另有 `/internal/assign|map|commit|invalidate|shards...` 内部接口（含
`POST /internal/shards/batch` 批量取片：同批单项失败不影响其他可读分片）与
`/fault`、`/health`、`/status` 接口，供协调者调用。

## 典型恢复流程

```text
提交作业(切片指定节点)
  -> POST /map（可只对某节点）-> POST /commit
  -> 拉回部分分片（归并端保留）
  -> POST /nodes/mapnode2/fault {"online": false}   # 节点掉线，本地分片 503
  -> GET  /jobs/{id}/pending-recompute               # 看待补算清单
  -> POST /jobs/{id}/recover                         # 其他节点按原切片补算并拉回
  -> GET  /jobs/{id}/partitions                      # 已齐分区照常返回汇总
```

## 设计说明

* **网关抽象**：`NodeGateway` 把同进程调用与 HTTP 调用统一成同一接口，协调者逻辑不感知部署形态；HTTP 模式下连接失败自动翻译为 `503 ServiceUnavailable`。
* **批量取片并发模型**：`/pull-all` 在归并端锁内只做受理快照与请求体构造，
  随后用线程池对各供片节点并发发起一次批量请求，回包到达即短暂持锁逐片入账。
  因此某个慢节点阻塞时，其他节点的分片与分区查询计数仍实时可见，值班员也能
  随时改派仍缺片的切片。
* **attempt 机制**：每次补算 `attempt + 1`，旧尝试在节点侧与归并端两侧同时作废，杜绝迟到分片污染结果。
* **线程安全**：所有服务状态由 `RLock` 保护，FastAPI 同步路由在线程池中执行也安全。
* **内存态**：演练服务不做持久化，重启即重置，符合本地演练定位。
