# 本地制品平台（规则发布演练）

一个可在本机完整演练「规则发布 / 暂停 / 恢复 / 回退」的制品平台：多入口接收作业，
每个作业先**生成制品**、再**校验**，两步可以相隔很久，而且始终使用**作业受理时该入口
生效的那一版规则**，即使期间发生放行、暂停或回退。

纯 Python 3.11 标准库实现，持久化使用本机 SQLite（WAL 模式），无第三方依赖。

```
python3 scripts/drill.py          # 一条命令，约 56 秒，打印可读结论
```

---

## 快速开始

```bash
# 一键演练（自带临时状态目录 .run/，跑完自动停掉所有进程）
python3 scripts/drill.py

# 手动启动平台（dispatcher + 2 生成实例 + 2 校验实例）
scripts/start_lab.sh              # 全新状态
scripts/start_lab.sh --keep       # 保留上次状态（用于验证重启后续跑）

# 另一个终端里操作
python3 -m artifact_platform.cli status
python3 -m artifact_platform.cli accept eu-orders \
        --fixture fixtures/jobs/eu-orders.json
python3 -m artifact_platform.cli release v2 \
        --entrypoints eu-orders,us-orders,apac-orders --batch-size 2
python3 -m artifact_platform.cli pause 1      # 1 是 round_id
python3 -m artifact_platform.cli resume 1
python3 -m artifact_platform.cli next 1
python3 -m artifact_platform.cli rollback 1
python3 -m artifact_platform.cli watch        # 实时看版本/批次/作业进度
```

`scripts/drill.py` 会启动全部进程、跑完 27 个断言、再关闭进程；退出码 0 表示全部通过。
它在 80 秒内完成（实测约 56 秒）。

---

## 设计

### 进程与端口

| 进程 | 数量 | 默认端口 | 说明 |
|---|---|---|---|
| dispatcher | 1 | API `9200` | 调度 + HTTP API + 状态查询 |
| generator 实例 | 2 | `9101/9102` | 生成制品，单线程处理 |
| validator 实例 | 2 | `9201/9202` | 校验制品，单线程处理 |

所有进程都是 `python3 -m artifact_platform.<module>`。配置见 `config/local.json`。

### 数据模型（SQLite，`.run/platform.db`）

- `entrypoints(id, current_version, …)` —— 每个入口当前生效的版本，**唯一事实来源**。
  受理作业时在同一个 `BEGIN IMMEDIATE` 事务里读取版本并写入作业，因此一批放行与一次
  受理不会交错（受理到的版本一定与放行提交的版本一致）。
- `jobs(accepted_version, generation_state, validation_state, gen_version_used, val_version_used, …)`
  —— 作业受理时**绑定**版本，生成/校验两步各自记录实际使用版本、实例、是否发生重载。
- `rounds / round_entrypoints / batches` —— 发布轮次、每个入口本轮开始前的版本
  （`pre_version`）、批次进度。
  
调度进程、处理实例重启后，这些状态都在 SQLite 里，查询与续跑不依赖内存。

### 关键语义（均有对应测试）

1. **版本绑定**：作业受理时把入口当时的 `current_version` 写入 `accepted_version`；
   后续生成、校验只用这个版本（T1、T5、T12、T13：连制品文件里也带版本）。
2. **批量放行 / 暂停**：一轮把入口按 `batch_size` 分批；暂停后已放行入口继续按新版接单，
   未放行批次仍按各自旧版接单（T2、T3）。
3. **回退**：已放行的入口各自恢复到本轮开始前的 `pre_version`；未放行的保持不变；
   回退提交后新受理的作业立刻使用恢复后的版本（T4）。
4. **跨轮**：上一轮还有作业没做完，也能开启下一轮（T5 起就发生在前一轮作业仍在跑时）。
5. **实例装载与复用**：每实例同时只装载一版；所需版本已装载则复用、不重载；
   正在执行的调用会把实例「钉住」，期间不会换版本（T7、T8a）。
6. **慢调用隔离**：一个实例被慢调用占用时，调度会改用同类另一个空闲实例，
   必要时由它装载所需版本，作业继续处理（T6）。
7. **重启续跑**：dispatcher 重启后发布进度、暂停状态、作业绑定都保留；
   已保存生成结果的作业从校验继续，不重复生成（T9、T9b、T10）；
   实例重启后另一实例接管（T11）。
8. **可观测**：`GET /status` 返回各入口当前版本、批次进度、每个作业两步的实际版本、
   各实例装载状态（T14）；CLI `status` / `watch` 渲染成人可读表格。

---

## 实例如何选择与装载版本

dispatcher 每次执行一步时：

1. 用 `UPDATE … WHERE generation_state='pending'`（或 `validation_state='pending'`）原子认领，
   保证同一作业不会被两个调度线程重复执行；
2. 查每个同类实例的 `/health`，跳过正在执行调用或正在重载的实例；
3. 优先挑**已经装载所需版本**的空闲实例（省去重载），并避开此前拒绝该版本的实例；
4. 在进程内对该实例加锁后才调用 `/load`（仅在版本不同才会真正重载）然后调用业务接口，
   锁一直持有到调用返回 —— 正在执行的调用不会被换版本；实例服务端也用同一把锁自保；
5. 没有空闲实例时把该步骤退回 pending，稍后重试，不丢失作业；若同类所有实例都拒绝装载
   该版本，则该步骤明确失败（不是无限重试）。

慢调用只占用它自己那个实例；调度立即尝试另一个实例。

### 实例摘流（drain）：停止接单但仍可查询进度

运维在**慢校验仍在跑**时也能让某个实例停止接单，并立刻拿到确认；确认之后该实例
不会再开始任何新校验，但已经开始的调用不受影响，继续执行到出结果。

状态机（SQLite `instance_states.key/service/state`，跨 dispatcher / 实例重启持久）：

```
active --request drain--> draining --ack--> draining --call 返回且无在途--> drained --resume--> active
```

- **确认（ack）**：`POST /instances/{key}/drain` 直接返回 `acked: true`，即使该实例
  正在执行慢调用。确认与「启动新调用」在同一个 `inst.admit` 锁下提交，因此确认返回后
  不会再有新调用开始；若某调度线程在确认前已经完成装载并把步骤挂到该实例，它在真正
  发出业务调用前还会再检查一次，检查到 drain 就把步骤改派。
- **已换载但未开跑 → 改派**：如果某步骤已经在该实例上完成 `/load`（装载了所需版本）
  但业务调用还没开始，而此刻 drain 被确认，则把该步骤退回 pending，连同绑定的
  `accepted_version` 不变，由另一个可用实例重新领取。事件
  `step_rerouted_before_start` 记录 job、实例、版本与当时已装载的版本。
- **已开跑 → 继续执行**：drain 只影响「是否开始新调用」，进行中的调用照常完成；
  作业完成后仍可 `GET /jobs/{id}` 查到结果。
- **可停机（safe to stop）**：只有该实例**没有在途调用**（调度侧 token 为 None，且
  `/health` 报 `busy=false`）时，才会从 `draining` 变为 `drained`。因此「先看到作业查询
  有结果，再报告可停机」在时间上成立（D4 断言 `drained_at >= 作业 completed 的 updated_at`）。
- **排空期间同类空闲实例继续处理**：只要同类还有 `active` 实例，到期（
  `validation_not_before<=now`）的作业就继续被领取，并且仍使用**受理时绑定**的版本；
  运行中把校验压后到重启之后也一样（D5、D6）。
- **调度重启后仍能查询并继续排空**：drain 状态与未完成作业都在 SQLite 里；重启后
  `/instances` 仍然显示原状态，对新作业的接受与排空继续，对已 drained 实例再次
  `drain` 是幂等的并返回 `acked`（D6）。
- **实例停机再启动**：进程重启不改变持久化 drain 状态，所以实例健康后仍**不接单**；
  只有显式 `POST /instances/{key}/resume`（CLI `instance-resume`）才把它放回 `active`
  重新接单（D8）。若同类所有实例都被 drained，作业留在队列里（`accepted`/`generated`），
  不会失败；恢复任一实例后继续处理（D7）。

CLI：

```bash
python3 -m artifact_platform.cli instances                    # 各实例 drain 状态
python3 -m artifact_platform.cli drain validator-a            # 请求摘流并等待确认
python3 -m artifact_platform.cli instance-safe-to-stop validator-a   # 退出码 0 = 可停机
python3 -m artifact_platform.cli instance-resume validator-a  # 显式恢复接单
```

> 演练用 `POST /instances/{key}/pre-start-delay`（毫秒）为 D3 制造「已换载未开跑」的
> 确定性窗口；正常运行不设置该值。

### 幂等与重启安全

生成/校验结果是 `(作业, 绑定版本, 载荷, 尝试序号)` 的纯函数，且制品写入用临时文件 +
原子 rename。因此重启后把 `running` 步骤重新派发是安全的，不会产生不一致的制品。
生成已提交 `completed` 的作业只续跑校验，不会重复生成。

`jobs.gen_attempts` / `val_attempts` 只在**真正调用实例**时 +1；因实例繁忙而退回 pending
不算一次尝试，便于区分「重试」与「排队」。

---

## 配置

`config/local.json`：

```json
{
  "api_port": 9200,
  "dispatcher_threads": 3,
  "entrypoints": [
    {"id": "eu-orders", "name": "EU orders intake", "initial_version": "v1"},
    ...
  ],
  "instances": [
    {"key": "generator-a", "service": "generator", "port": 9101},
    {"key": "generator-b", "service": "generator", "port": 9102},
    {"key": "validator-a", "service": "validator", "port": 9201},
    {"key": "validator-b", "service": "validator", "port": 9202}
  ]
}
```

- `initial_version` 只在数据库首次创建该入口时使用，之后不会被重置。
- 实例可选 `"fail_versions": ["vX"]` 模拟某个实例拒绝装载某版本。若只有部分实例拒绝，
  调度会自动改用能装载的实例；若同类所有实例都拒绝，该版本对应的作业会明确失败
  （错误信息写明「rejected by every … instance」），而不是静默降级或无限重试。

作业夹具在 `fixtures/jobs/`：正常的 EU/APAC/partner 订单、慢校验、预期失败各一份。
`payload` 里的 `fail_generation: true` / `fail_validation: true` 可触发受控失败路径。

---

## 测试命令

```bash
python3 scripts/drill.py            # 结果摘要 + 断言列表
python3 scripts/drill.py --verbose  # 结束前额外打印最终状态表（入口版本/批次/作业/实例）
```

输出示例（节选）：

```
[PASS] T1 one job: generate and validate both use the accepted version even across a release and a long gap
       accepted at v1, entrypoint now v2; gen=v1 val=v1 both v1
[PASS] T6 slow call on one instance does not stall the other
       normal job completed on validator-b in 4.1s while slow job still validating
...
[PASS] D1 drain is acknowledged while a slow validation still runs; the in-flight call keeps running
       acked validator-a in 0.027s with in-flight validation:…; job still validating
[PASS] D3 a step that already switched load but had not started is re-routed on drain; its accepted-bound version is preserved
       validator-a loaded v1 but did not start; re-routed and validated on validator-b under v1
...
DRILL RESULT: 27/27 checks passed in 55.7s
  within the 80 s budget (55.7s)
```

失败时退出码非 0，并打印未通过项及断言信息。

---

## 目录

```
artifact_platform/
  db.py             SQLite 模式、事务、事件、重启恢复
  control.py        放行/暂停/恢复/回退 状态机、受理作业、状态查询
  dispatcher.py     调度线程、实例选择、摘流/改派、HTTP API、/status
  worker_server.py  生成/校验实例（单线程，单版本装载）
  lab.py            进程编排（测试与脚本共用）
  cli.py            运维命令行
config/local.json   本地配置
fixtures/jobs/      作业夹具
scripts/drill.py    一键演练（80 秒内）
scripts/start_lab.sh 手动启动
```

## HTTP API 摘要

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/status` | 入口版本、批次进度、作业两步实际版本、实例状态 |
| GET | `/entrypoints` `/rounds` `/jobs` `/jobs/{id}` | 明细查询（`?status=`、`?entrypoint_id=` 等过滤） |
| POST | `/jobs` | 受理作业（可带 `gen_delay_ms`、`val_delay_ms`、`validation_not_before`） |
| POST | `/release` | 开启一轮（`target_version`、`entrypoints`、`batch_size`） |
| POST | `/release/{id}` | `action` = `pause` / `resume` / `next` / `rollback` |
| GET | `/instances` | 各实例 drain 状态、在途调用、已装载版本 |
| POST | `/instances/{key}/drain` | 请求摘流并立即返回确认（`acked`、`in_flight`、`safe_to_stop`） |
| POST | `/instances/{key}/resume` | 显式恢复接单（唯一能重新放回 active 的入口） |
| POST | `/instances/{key}/pre-start-delay` | 演练专用：制造「已换载未开跑」窗口 |
