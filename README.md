# 本地制品平台（规则发布演练）

一个可在本机完整演练「规则发布 / 暂停 / 恢复 / 回退」的制品平台：多入口接收作业，
每个作业先**生成制品**、再**校验**，两步可以相隔很久，而且始终使用**作业受理时该入口
生效的那一版规则**，即使期间发生放行、暂停或回退。

纯 Python 3.11 标准库实现，持久化使用本机 SQLite（WAL 模式），无第三方依赖。

```
python3 scripts/drill.py          # 一条命令，约 40 秒，打印可读结论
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

`scripts/drill.py` 会启动全部进程、跑完 19 个断言、再关闭进程；退出码 0 表示全部通过。
它在 80 秒内完成（实测约 43 秒）。

### 双调度进程高可用演练（并行派单 / 接管 / 回退）

平台已扩展为**两个调度进程同时派单**的 active-active 形态：两个 dispatcher
（`ha-a` :9300、`ha-b` :9301）共用同一个 SQLite 状态库与同一批 4 个处理实例，
入口版本、批次、暂停/回退进度、作业绑定全部以 SQLite 为唯一事实来源。

```bash
python3 scripts/ha_drill.py          # 一条离线命令，实测约 32 秒，10 项检查，<80 秒
```

该命令自带临时状态目录（默认 `$TMPDIR/artifact-platform-ha`，见下文「本地文件系统说明」），
启动 4 个共用实例 + 2 个调度进程，跑完后自动清理，退出码 0 表示全部通过。
输出按三个主题给出可读证据：

- **并行派单**：6 个作业由两个调度进程分别认领（DB 中 `gen_dispatcher/val_dispatcher`
  与各自日志双重佐证），每一步实际调用次数均为 1；
- **故障接管**：
  - `kill -9` 一个调度进程（其名下有一个 8s 慢校验正在某存活实例上执行）后，
    存活调度在 **0.4s** 内把新作业派到另一个空闲校验实例，比原慢调用结束提前约 7.6s；
  - 存活调度通过处理实例新增的 `GET /calls` 调用注册表，**接回**被杀调度遗留在存活实例上
    的在途校验结果（CAS 提交，事件 `step_adopted`），该作业 `val_attempts=1`、注册表只有
    一条 done 记录，不重复执行；
  - 随后把被杀调度按原名/端口重启，再制造一个 8s 慢**生成**并杀掉其归属调度，
    另一端同样从存活生成实例的注册表**接回在途制品**（`gen_attempts=1`），
    作业随即用该制品接续校验完成；两次杀调度分别覆盖了 ha-a / ha-b 两个方向；
  - `kill -9` 一个处理实例后，其在途步骤随进程中断，被重派到同类存活实例完成
    （`val_attempts=2`：一次随实例死亡、一次真实重派）；
  - 对已确认作业注入携带异版结果的「迟到响应」，compare-and-set 提交返回 `applied=False`，
    作业状态/结果/版本与制品文件（sha256 + mtime）均不被覆盖，并留下 `late_result_ignored` 事件；
- **回退与版本**：暂停/批次进度经两个调度 API 与 SQLite 三方一致；轮次回退后
  eu/us 恢复 `v1`，回退后新受理作业立即绑定 `v1` 并按 `v1` 完成，而回退前受理、
  绑定 `v3` 的作业（含被接管/重派的慢作业）全部仍按 `v3` 完成；带已存制品的作业
  到点直接校验，`gen_attempts=1` 不重复生成。

手动起双调度实验室：

```bash
scripts/start_ha.sh                 # 4 实例 + ha-a:9300 + ha-b:9301，Ctrl-C 停止
python3 -m artifact_platform.cli --port 9300 status
python3 -m artifact_platform.cli --port 9301 status
```

HA 配置见 `config/ha.json`（独立端口段 9300/9301 与 9111/9112/9211/9212，
避免与单调度 `config/local.json` 的默认端口冲突）。

---

## 设计

### 进程与端口

| 进程 | 数量 | 默认端口 | 说明 |
|---|---|---|---|
| dispatcher | 1（旧演练）/ 2（HA 演练） | API `9200`；HA 为 `9300/9301` | 调度 + HTTP API + 状态查询；两个 HA 调度共用同一 DB |
| generator 实例 | 2 | `9101/9102`（HA 配置 `9111/9112`） | 生成制品，单线程处理 |
| validator 实例 | 2 | `9201/9202`（HA 配置 `9211/9212`） | 校验制品，单线程处理 |

所有进程都是 `python3 -m artifact_platform.<module>`。单调度配置见 `config/local.json`，
双调度配置见 `config/ha.json`。配置 `heartbeat_stale_seconds` 控制对端心跳超时判定
（默认 3s，心跳线程每 1s 写入 `dispatchers` 表）。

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

### 幂等与重启安全

生成/校验结果是 `(作业, 绑定版本, 载荷, 尝试序号)` 的纯函数，且制品写入用临时文件 +
原子 rename。因此重启后把 `running` 步骤重新派发是安全的，不会产生不一致的制品。
生成已提交 `completed` 的作业只续跑校验，不会重复生成。

`jobs.gen_attempts` / `val_attempts` 只在**真正调用实例**时 +1；因实例繁忙而退回 pending
不算一次尝试，便于区分「重试」与「排队」。

### 双调度 active-active 与故障接管

两个 dispatcher 进程以**完全对等**方式运行，不选主、不共享内存：

- **原子认领**：认领事务是 `BEGIN IMMEDIATE`，且 UPDATE 带 `WHERE <state>='pending'`
  条件并检查 `rowcount=1`；作业行还记录 `gen_dispatcher/val_dispatcher`（实际认领方）
  与调用时选定的 `gen_instance/val_instance`。两个调度不可能认领同一步。
- **调度注册表与心跳**：`dispatchers(id, pid, api_port, heartbeat_at, status)`；
  每个调度的独立心跳线程每秒续约。对端心跳超过 `heartbeat_stale_seconds` 或标记
  `stopped`（SIGTERM 优雅退出）即判定停机；同一 `--name` 重启后的旧在途行由新进程
  按「本进程 inflight 集合之外的 running 行」识别为上一代残留。
- **接管优先接结果、不重复执行**：每个调度的 reaper 线程每 0.5s 扫描 `running` 步骤，
  对属于死亡对端（或本进程上一代）的步骤，按记录的实例查询 worker 的
  `GET /calls?job_id=&step=` 注册表：
  - 记录 `done` → 用与正常返回相同的 CAS 提交函数落库（事件 `step_adopted`）；
  - 记录 `running` → 继续等待，绝不重新派发；
  - 记录 `error` → 走既有失败/重试路径；
  - 实例不可达超过宽限期、或 worker 已重启（注册表无记录）→ 条件 UPDATE 把步骤
    退回 pending（事件 `step_redispatch`），由任意存活调度重新派发到空闲实例。
- **迟到结果防护**：所有完成提交都是
  `UPDATE … SET state='completed' … WHERE id=? AND <step>_state='running'`，
  只有 `rowcount=1` 的调用方确认状态；落败方写 `late_result_ignored` 事件，
  不覆盖已确认的状态/合并结果。制品由 worker 以「临时文件 + fsync + 原子 rename」
  写入按作业命名的路径，且内容是 `(作业, 绑定版本, 载荷)` 的纯函数，重复写入字节一致。
- **控制面天然共享**：受理、放行、暂停、恢复、下一批、回退全部是对同一 SQLite 的
  短事务；任一调度 API 端口都能操作，另一个端口与直接读库看到完全相同的批次/暂停/
  回退进度。版本绑定规则在双调度下不变：受理事务内读 `entrypoints.current_version`
  并写入 `accepted_version`，生成与校验都只用该版本；回退只改入口当前版本，
  既有作业绑定与已完成两步的实际版本不受影响。

> 本地文件系统说明：本演练环境的 `/workspace` 是宿主机共享的 `fakeowner` 挂载，
> 两个进程高频并发写 SQLite/WAL 时可能出现 `database disk image is malformed`
> （单调度旧演练不受影响，仍可直接跑 `scripts/drill.py`）。因此 `ha_drill.py` 与
> `start_ha.sh` 默认把状态目录放在原生本地文件系统 `$TMPDIR` 下；需要放在仓库内时
> 用 `--run-dir .run-ha`（或 `RUN_DIR=.run-ha`）覆盖。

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
DRILL RESULT: 19/19 checks passed in 43.1s
  within the 80 s budget (43.1s)
```

失败时退出码非 0，并打印未通过项及断言信息。

---

## 目录

```
artifact_platform/
  db.py             SQLite 模式、事务、事件、调度注册表/心跳、重启恢复
  control.py        放行/暂停/恢复/回退 状态机、受理作业、状态查询
  dispatcher.py     调度线程、实例选择、CAS 结果提交、故障接管 reaper、HTTP API、/status
  worker_server.py  生成/校验实例（单线程，单版本装载，/calls 在途结果注册表）
  lab.py            进程编排（测试与脚本共用，支持命名双调度与端口覆盖）
  cli.py            运维命令行
config/local.json   单调度本地配置（9200 + 9101/9102/9201/9202）
config/ha.json      双调度 HA 配置（9300/9301 + 9111/9112/9211/9212）
fixtures/jobs/      作业夹具
scripts/drill.py    单调度一键演练（19 断言，80 秒内）
scripts/ha_drill.py 双调度并行派单/接管(生成+校验)/回退验证（10 检查，约 32 秒，80 秒内）
scripts/start_lab.sh   手动启动单调度平台
scripts/start_ha.sh    手动启动双调度 HA 平台
```

## HTTP API 摘要

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/health` | 进程存活与调度 id/pid/端口 |
| GET | `/dispatchers` | 已注册调度进程、心跳年龄与 alive 状态（HA） |
| GET | `/status` | 入口版本、批次进度、作业两步实际版本、实例状态 |
| GET | `/entrypoints` `/rounds` `/jobs` `/jobs/{id}` | 明细查询（`?status=`、`?entrypoint_id=` 等过滤） |
| GET | `/events` | 事件流（含 `step_adopted`、`step_redispatch`、`late_result_ignored`） |
| POST | `/jobs` | 受理作业（可带 `gen_delay_ms`、`val_delay_ms`、`validation_not_before`） |
| POST | `/release` | 开启一轮（`target_version`、`entrypoints`、`batch_size`） |
| POST | `/release/{id}` | `action` = `pause` / `resume` / `next` / `rollback` |

处理实例（worker）自身还提供 `GET /health`（含 `busy/current_call/loaded_version`）
与 `GET /calls?job_id=&step=`（调用注册表：`running/done/error` 记录及完成响应体），
供存活调度接回在途结果。
