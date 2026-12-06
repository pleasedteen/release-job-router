# 本地制品平台（规则发布演练）

一个可在本机完整演练「规则发布 / 暂停 / 恢复 / 回退」的制品平台：多入口接收作业，
每个作业先**生成制品**、再**校验**，两步可以相隔很久，而且始终使用**作业受理时该入口
生效的那一版规则**，即使期间发生放行、暂停或回退。

纯 Python 3.11 标准库实现，持久化使用本机 SQLite（WAL 模式），无第三方依赖。

```
python3 scripts/drill.py          # 一条命令，约 40 秒，打印可读结论
```

取消能力有独立的一条离线命令（约 18 秒，10 个断言，详见下文「作业取消」）：

```
python3 scripts/cancel_drill.py  # 取消三阶段 + 取消/完成竞态 + 重启后状态，80 秒内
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
python3 -m artifact_platform.cli cancel <job-id> --reason "值班员取消"   # 排队中/生成中/校验中均可
python3 -m artifact_platform.cli job <job-id>        # 查看 cancelled 状态与取消阶段/原因
python3 -m artifact_platform.cli watch        # 实时看版本/批次/作业进度
```

`scripts/drill.py` 会启动全部进程、跑完 19 个断言、再关闭进程；退出码 0 表示全部通过。
它在 80 秒内完成（实测约 43 秒）。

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
9. **取消**：排队中/生成中/校验中均可经 CLI/API 取消，终态 `cancelled` 可查；
   取消与完成的竞态由状态 CAS 仲裁、先提交者胜；取消后停发新制品/校验派发/结果提交，
   已提交制品仍可查；在途慢调用被即时中止，原实例在原定结束前复用已装载规则接同版本
   新任务；重启后取消状态保留、已取消作业不重派、其他作业按受理版本继续
   （`scripts/cancel_drill.py` C1–C9 全覆盖）。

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

### 幂等与重启安全

生成/校验结果是 `(作业, 绑定版本, 载荷, 尝试序号)` 的纯函数，且制品写入用临时文件 +
原子 rename。因此重启后把 `running` 步骤重新派发是安全的，不会产生不一致的制品。
生成已提交 `completed` 的作业只续跑校验，不会重复生成。

`jobs.gen_attempts` / `val_attempts` 只在**真正调用实例**时 +1；因实例繁忙而退回 pending
不算一次尝试，便于区分「重试」与「排队」。

---

## 作业取消（值班员入口）

值班员通过**既有入口**取消作业：CLI `python3 -m artifact_platform.cli cancel <job-id>`
或 HTTP `POST /jobs/{id}/cancel`（body 可带 `reason` / `by`）。排队中
（`generation_state/validation_state='pending'`）、生成中、校验中的作业都可取消；
成功后 `GET /jobs/{id}`、`GET /jobs?status=cancelled`、`GET /status` 与 `cli status/job`
都能查到 `status='cancelled'` 以及 `cancel_stage`
（`generation-queue` / `generation` / `validation-queue` / `validation`）、
`cancelled_at`、`cancel_reason`、`cancel_by`。重复取消幂等返回；对已
`completed`/`failed` 的作业取消返回 `409`。

取消的提交与后续防护全部落在 SQLite 条件更新上：

1. **取消即终态**：`cancel_job` 在一个 `BEGIN IMMEDIATE` 事务里执行
   `UPDATE jobs SET status='cancelled' ... WHERE id=? AND status IN
   ('accepted','generating','generated','validating')`；pending 步骤直接置为
   `cancelled`，调度认领查询只认 `pending`，因此排队作业不会再被派发。
2. **取消与完成的竞态，先提交的终态为准**：生成/校验完成的回写是
   `... WHERE id=? AND status='generating'/'validating'` 的 CAS，取消也是 CAS；
   SQLite 写事务串行化，两个终态提交只有一个生效。若完成先提交（`completed`），
   取消事务的条件更新命中 0 行并返回 409；若取消先提交，迟到的完成回写 0 行，
   结果被丢弃，调度线程把仍为 `running` 的步骤对账为 `cancelled`。
3. **取消生效后停止三类动作**：不再发布新制品（生成完成 CAS 失败即不写
   `artifact_path/result`）、不再派发校验（校验认领要求
   `generation_state='completed' AND validation_state='pending'`，取消后为
   `cancelled`）、不再提交新校验结果（校验完成 CAS 同样被拒）；派发前还有一道
   `... WHERE status<>'cancelled'` 的尝试计数闸门，选中/装载期间被取消也不会真正
   调用实例。
4. **已提交制品仍可查**：生成已完成的作业被取消时，`artifact_path` 与生成结果原样
   保留；`GET /jobs/{id}/artifact` 可直接取回制品文件（文件内仍带受理版本），
   磁盘文件也不删除。
5. **在途慢调用快速中止 + 原实例复用**：取消事务提交后，dispatcher 按进程内
   `active_calls` 登记表向**正在执行该调用的那个实例**发 `POST /cancel`；实例的慢
   等待是可中断的 `Event.wait(delay)`，收到信号立即返回 `{"cancelled": true}`，
   在计算/写制品之前退出，因此原实例在慢调用**原定结束时刻之前**就释放。该实例
   仍装载着同一版规则，紧接着的同版本新任务在选实例时优先命中它、`/health` 显示
   `loaded_version` 相同而跳过 `/load`（`load_count` 不变、作业
   `gen/val_load_performed=0`）。取消信号万一丢失也安全：完成 CAS 与重启恢复兜底。
6. **重启不重派已取消作业**：dispatcher 启动时 `rewind_incomplete_steps`
   跳过 `status='cancelled'` 的行，随后 `recover_cancelled_steps` 把取消时仍标记
   `running` 的步骤对账为 `cancelled`。取消状态与尝试计数都在 SQLite，重启后可查、
   不重派；其他作业（含重启前受理、绑定版本）继续按 `accepted_version` 执行。

### 取消专项离线命令

```bash
python3 scripts/cancel_drill.py          # 约 18 秒，10 个断言，退出码 0 表示全部通过
python3 scripts/cancel_drill.py --verbose  # 结束前额外打印最终状态表
```

该命令使用独立配置 `config/cancel.json`（API `9300`、generator `9311`、
validator `9321`，每类一个实例以便确定性验证「原实例接新任务 + 复用规则」）和独立
状态目录 `.run-cancel/`，不依赖网络或第三方包。10 项检查覆盖：排队生成取消且同实例
慢作业不受影响（C1）、排队校验取消后制品仍可查（C2）、在途生成取消的快速中止与
原实例同版本复用且新任务早于原调用截止（C3，实测中止约 0.01–0.2s、新任务在原定
8s 截止前约 7s 完成）、在途校验取消与校验实例复用（C4）、完成先提交时取消 409
（C5）、24 轮真实并发的取消/完成 CAS 仲裁（C6，两种先后都可能出现且每轮恰有一个
终态赢家）、CLI 子进程入口与冲突退出码和 `cli status` 渲染（C7）、dispatcher
重启后取消状态可查/尝试计数冻结/孤儿 running 步骤对账/其他作业按 v1 续跑（C8）、
80 秒预算（C9）。原始 `scripts/drill.py` 的 19 项回归在改动后仍全部通过（约 43s）。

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
python3 scripts/drill.py            # 结果摘要 + 断言列表（既有发布语义，19 项）
python3 scripts/drill.py --verbose  # 结束前额外打印最终状态表（入口版本/批次/作业/实例）

python3 scripts/cancel_drill.py     # 取消专项：取消/竞态/重启，10 项，约 18 秒
python3 scripts/cancel_drill.py --verbose
```

输出示例（节选）：

```
[PASS] T1 one job: generate and validate both use the accepted version even across a release and a long gap
       accepted at v1, entrypoint now v2; gen=v1 val=v1 both v1
[PASS] T6 slow call on one instance does not stall the other
       normal job completed on validator-b in 4.1s while slow job still validating
...
DRILL RESULT: 19/19 checks passed in 43.1s
  within the 80 s budget (43.1s)
```

失败时退出码非 0，并打印未通过项及断言信息。

---

## 目录

```
artifact_platform/
  db.py             SQLite 模式、事务、事件、重启恢复、取消步骤对账与迁移
  control.py        放行/暂停/恢复/回退 状态机、受理作业、取消作业、状态查询
  dispatcher.py     调度线程、实例选择、HTTP API、/status、取消信号与完成 CAS
  worker_server.py  生成/校验实例（单线程，单版本装载，可中断的慢调用与 /cancel）
  lab.py            进程编排（测试与脚本共用）
  cli.py            运维命令行（含 cancel 子命令）
config/local.json   本地配置（2 生成 + 2 校验，端口 9200/9101-9202）
config/cancel.json  取消专项演练配置（1 生成 + 1 校验，端口 9300/9311/9321）
fixtures/jobs/      作业夹具
scripts/drill.py          一键发布演练（80 秒内，19 断言）
scripts/cancel_drill.py   一键取消演练（80 秒内，10 断言）
scripts/start_lab.sh      手动启动
```

## HTTP API 摘要

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/status` | 入口版本、批次进度、作业两步实际版本与取消信息、实例状态 |
| GET | `/entrypoints` `/rounds` `/jobs` `/jobs/{id}` | 明细查询（`?status=`、`?entrypoint_id=` 等过滤；`?status=cancelled`） |
| GET | `/jobs/{id}/artifact` | 取回作业已提交的制品文件（取消后仍可查；无制品时 404） |
| POST | `/jobs` | 受理作业（可带 `gen_delay_ms`、`val_delay_ms`、`validation_not_before`） |
| POST | `/jobs/{id}/cancel` | 取消排队中/生成中/校验中的作业（body 可带 `reason`、`by`；终态冲突返回 409） |
| POST | `/release` | 开启一轮（`target_version`、`entrypoints`、`batch_size`） |
| POST | `/release/{id}` | `action` = `pause` / `resume` / `next` / `rollback` |
| POST | `:worker/cancel`（实例 9101/9102/9201/9202 等） | 实例内部接口：中断在途慢调用（dispatcher 调用，值班员不直接使用） |
