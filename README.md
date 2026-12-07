# Source Preparation Service（隔离网构建线单体仓组件源码准备）

为隔离网构建机提供的 FastAPI 源码准备服务：构建线通过 HTTP 指定**构建线标识 + 提交 SHA + 单体仓内目录**，服务从本地 Git 部分克隆缓存中只补取目标目录缺失的 blob，生成一份**脱离源仓与缓存后仍可按原 SHA 稀疏检出**的独立 Git 副本（保留执行位与符号链接），打包下载并发布为该构建线的现行副本。

同一条构建线的请求按受理顺序分配单调序号；先受理但后完成的请求**不能覆盖**后受理且已发布的副本。准备新版期间，旧的现行副本始终可下载；补取或离线试检出失败时，现行副本保持不变。

- 技术栈：Python 3.11 + FastAPI + Uvicorn + Pydantic v2 + 原生 Git 命令（无 GitPython 依赖）
- 启动方式：Docker Compose（附本地样例源仓 `source-repo/` 与样例请求脚本）
- 自测：`bash scripts/self_test.sh`（106 项端到端检查全部通过）+ `python3 -m unittest tests.test_units`（7 项）

---

## 1. 需求逐条对照

| 需求 | 实现位置 | 说明 |
|---|---|---|
| FastAPI 源码准备接口，调用方指定提交 SHA 和目录 | `app/main.py` `POST /api/v1/prepare` | 兼容 `line_id/line/build_line`、`sha/commit/commit_sha`、`path/dir/directory` 等字段别名；同时挂载 `/api/v1`、`/api`、根路径三套前缀 |
| 调用方为构建线指定 | 请求体 `line_id` | 每线独立序号、状态与现行指针；`GET /api/v1/lines/{line}/current` |
| 本地 Git 部分克隆已有提交和树 | `app/gitops.py::ensure_cache` | 启动时 `git clone --bare --filter=blob:none`；之后每任务 `git fetch --filter=blob:none` 同步提交与树。实测克隆后缓存只有 3 commit + 29 tree、**0 blob** |
| 回源只补取目标目录缺失的 blob | `collect_path_objects` / `find_missing_oids` / `backfill_target_blobs` | 枚举 `SHA:path` 递归条目与全部树；用 `--batch-all-objects` 本地清单求差集（不触发 promisor 惰性回源）；仅把缺失 blob 用源仓 `pack-objects` 打包、`unpack-objects` 入缓存。日志与结果含 `requested/fetched/pack_bytes` |
| 下载的 Git 副本脱离源仓和缓存后仍能按原 SHA 稀疏检出 | `build_artifact` + `offline_trial` + `make_archive` | 每任务新建独立仓库，只导入固定 SHA 的 commit、根树、全部树与目标 blob；配置非 cone 精确稀疏模式 `/<path>/**`；检出后逐项校验内容/模式/符号链接；再复制副本、清空工作树、用净化环境（无全局配置、`GIT_NO_LAZY_FETCH=1`）离线重新检出；产物无 remote、无 alternates；打包 `git-copy/` + `PREPARE_INFO.json` 的 tar.gz |
| 保留执行位和符号链接 | `_checkout_and_verify` + tarfile | Git 按 mode 检出（`core.fileMode/symlinks=true`、`autocrlf=false`）；校验 `100755` 可执行位、`120000` 符号链接及其目标字节；tar 保留 symlink 与权限 |
| 准备新版时可继续下载现行副本 | `Store` 指针 + 下载端点 | 新任务在后台线程池执行，发布前不动 `lines.json` 的 `current`；`/lines/{line}/current/download` 始终指向最近一次成功发布 |
| 补取或离线试检出失败就沿用现行副本 | worker 异常处理 + CAS 发布 | 任何阶段失败 → 作业 `failed` 并记录错误，不调用发布；现行指针与 `current` 符号链接不变；坏 SHA / 不存在目录已实测 |
| 同一构建线先受理后完成不能盖过后受理且已发布的副本 | `Store.create_job` 序号 + `Store.publish` CAS | 受理时按线分配递增 `seq`；发布时若现行副本 `seq` 更大，本作业置 `superseded` 且不切换指针（其作业级归档仍可按 job id 下载） |
| Docker Compose 启动 + 本地源仓 + 样例 API 请求 | `docker-compose.yml`、`Dockerfile`、`source-repo/`、`scripts/sample_api_requests.sh`、`scripts/demo_ordering.py` | 见第 4、6 节 |
| 交付前核对、自测、写明结果与待完成项 | 本文档 + `docs/` 日志 + `tests/` | 见第 8、10 节 |

---

## 2. 架构与数据流

```
构建线调用方                FastAPI 进程（单 uvicorn）
   │  POST /api/v1/prepare {line_id, sha, path}
   ▼
 Store(jobs.json / lines.json, 线程锁 + 原子替换)
   │  受理：按线分配 seq（受理顺序），作业入队
   ▼
 ThreadPoolExecutor(WORKER_CONCURRENCY=4)  ── 每作业一个线程
   │
   ├─ 1. ensure_cache()  串行化；缓存 <DATA>/cache/monorepo-cache.git
   │      裸仓 + partialclonefilter=blob:none，origin = file:///data/source-repo
   ├─ 2. resolve_commit(sha) / require_directory(sha, path)
   ├─ 3. collect_path_objects()
   │      ls-tree -r -t SHA          → 全部树 OID
   │      ls-tree -r SHA -- <path>   → 目标条目（文件/可执行/符号链接）
   ├─ 4. find_missing_oids()  本地对象清单求差（不回源）
   ├─ 5. backfill_target_blobs()
   │      源仓 pack-objects(仅缺失 blob OID) → 临时 pack
   │      → 缓存 unpack-objects            （唯一回源数据传输）
   ├─ 6. build_artifact()  <DATA>/artifacts/<line>/jobs/<job>/repo
   │      git init → 导入 [SHA commit + 根树 + 全部树 + 目标 blob]
   │      sparse-checkout init --no-cone; set --no-cone /<path>/**
   │      checkout -f --detach <SHA> → 逐项校验
   ├─ 7. offline_trial()  复制到 trial/，清空工作树，净化环境离线重检出+校验
   ├─ 8. make_archive()  source-copy.tar.gz（git-copy/ + PREPARE_INFO.json）
   └─ 9. Store.publish() CAS：
          现行 seq > 本作业 seq → superseded（不发布）
          否则 → 写 lines.json current，原子替换 artifacts/<line>/current 符号链接
```

下载：

- `GET /api/v1/lines/{line}/current/download`：构建线常用，永远取该线最新**已发布**副本。
- `GET /api/v1/jobs/{job_id}/download`：取指定作业归档（包括被判定 `superseded` 的作业，便于审计/回溯）。
- 响应头 `X-Artifact-SHA256` 与 `PREPARE_INFO.json` / 状态记录中的 `archive_sha256` 一致。

### 为什么用非 cone 精确模式 `/<path>/**`

Git cone 模式 `sparse-checkout set components/web-console` 除目标目录外，还会把**各级父目录中的直接文件**（例如仓库根的 `README.md`）纳入检出。若产物只含目标子树 blob，检出会因缺少这些父级文件 blob 而返回非零。非 cone 的 `/<path>/**` 精确模式只检出目标子树，与“只补目标目录 blob”的最小化目标严格一致，且在仅有路径对象的仓库中 `checkout` 返回 0、文件/模式/链接全部正确（已实测）。被排除的兄弟路径若其 blob 不在产物中，Git 可能向 stderr 打印 `invalid object ...` 提示，但不影响退出码与目标检出（自测以退出码 + 逐文件内容/模式/链接断言为准）。

### 一个环境坑（已处理）

Debian/Ubuntu（含 `python:3.11-slim-bookworm` 自带的 Git 2.39）默认 `uploadpack.allowFilter=false`：对 `file://` 源仓执行 `git clone --filter=blob:none` 时，服务器不广告 `filter` 能力，客户端静默忽略过滤并拉全量 blob（普通本地路径克隆则直接忽略 filter 并硬链接全部对象）。本服务通过三处保证部分克隆真实生效：

1. 样例源仓生成脚本写入 `uploadpack.allowFilter/allowReachableSHA1InWant/allowAnySHA1InWant=true`；
2. Compose/Dockerfile 设置 `GIT_CONFIG_COUNT/KEY/VALUE` 环境变量（会被 clone 派生的 `git upload-pack` 子进程继承）；
3. `app/config.py` 用 `setdefault` 注入同样配置，脱离 Compose 直接运行也生效。

实测缓存克隆后对象类型为 `{commit: 3, tree: 29}`、blob 为 0。

---

## 3. 目录结构

```
/workspace
├── app/                     # FastAPI 服务
│   ├── main.py              # 路由、健康检查、下载、wait 同步等待
│   ├── models.py            # 请求模型与字段别名/校验
│   ├── store.py             # jobs.json / lines.json 持久化 + 序号 CAS 发布
│   ├── gitops.py            # 部分克隆、按路径补 blob、产物构建、离线试验、打包
│   ├── worker.py            # 线程池编排、阶段事件、发布与 current 符号链接
│   └── config.py            # 环境变量配置
├── scripts/
│   ├── create_sample_repo.sh  # 生成 ./source-repo 样例单体仓（3 提交/3 组件/执行位/符号链接/空格文件名）
│   ├── sample_api_requests.sh  # 端到端样例请求（健康→准备→轮询→下载→解包→离线复检）
│   ├── demo_ordering.py       # 同线乱序完成顺序保证演示（3s 延迟 A vs 即时 B）
│   └── self_test.py / .sh    # 106 项端到端自测（自动起停 uvicorn、重启持久化）
├── tests/test_units.py      # 路径规范化、请求别名、发布 CAS 单测（7 项）
├── source-repo/             # 随交付附带的本地样例源仓（真实 .git，已生成）
├── docs/                    # 实测日志（selftest-final.log / sample-run.log / ordering-run.log）
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

运行期数据（Compose 命名卷 `source-prep-service-data`，本地自测在临时目录）：

```
<DATA_DIR>/
├── state/jobs.json, lines.json     # 作业与每线现行指针（原子写）
├── cache/monorepo-cache.git/       # 裸的 blob-less 部分克隆缓存
├── artifacts/<line>/
│   ├── current -> jobs/<job_id>    # 原子替换的现行副本符号链接
│   └── jobs/<job_id>/
│       ├── repo/                   # 独立 Git 副本（含 .git 与已稀疏检出的工作树）
│       └── source-copy.tar.gz      # 下载归档（含 PREPARE_INFO.json）
└── tmp/                            # 回源 pack 临时文件
```

---

## 4. 快速开始

### 方式 A：Docker Compose（推荐，任务要求路径）

```bash
# 1) 样例源仓已随交付生成在 ./source-repo；如需重建：
./scripts/create_sample_repo.sh

# 2) 构建并启动（API 监听宿主 8080）
docker compose up --build

# 3) 另一个终端运行样例请求
bash scripts/sample_api_requests.sh

# 4) 观看同线乱序完成的顺序保证演示
python3 scripts/demo_ordering.py http://127.0.0.1:8080

# 5) 一键全量自测（在宿主机直接起 uvicorn，不需要 Docker）
bash scripts/self_test.sh
```

Compose 要点：

- `./source-repo:/data/source-repo:ro`：本地源仓只读挂载；
- 命名卷 `source-prep-service-data:/data`：缓存/状态/产物持久化，`restart`/`up` 不丢；
- 容器以 root 运行（避免绑定挂载宿主 uid 权限问题），所有 git 调用带 `-c safe.directory=*`；
- 内置 `/healthz` 健康检查。

> 本交付环境的沙箱没有 Docker 守护进程且无 root，因此未能在此处实际 `docker compose up --build`；已用 Docker CLI 29.10.1 + Compose v5.8.1 执行 `docker compose config --quiet`（rc=0，渲染正确），并在本机以与镜像相同的 Python 3.11 / Git 2.39.5 和 `requirements.txt` 锁定版本原生跑通全部流程（见第 8 节）。在具备 Docker 的评审环境中可直接按上述命令启动。

### 方式 B：本机直接运行

```bash
python3 -m pip install -r requirements.txt
export DATA_DIR=/tmp/source-prep-data
export SOURCE_REPO=$PWD/source-repo
export SOURCE_URL=file://$PWD/source-repo
uvicorn app.main:app --host 127.0.0.1 --port 8080
```

依赖版本（实测）：fastapi 0.115.6、uvicorn 0.34.0、pydantic 2.14.4（`requirements.txt` 约束 `pydantic>=2.7,<3`）。

### 构建线拿到归档后的用法

```bash
tar -xzf source-demo-web-console-d07cfde82395-components_web-console.tar.gz
cd git-copy
git rev-parse HEAD                 # == 请求的原 SHA（d07cfde8…）
git sparse-checkout list           # /components/web-console/**
ls -l components/web-console/bin/build.sh   # -rwxr-xr-x 执行位保留
readlink components/web-console/bin/run      # -> build.sh 符号链接保留
# 之后即可在 components/web-console 内执行该组件的构建
```

归档根目录另有 `PREPARE_INFO.json`，记录完整 SHA、路径、回源统计、检出/离线试验统计、归档 sha256。

---

## 5. API 参考

### `POST /api/v1/prepare`（主路径；`/api/prepare`、`/prepare` 等价）

请求体（JSON）：

| 字段 | 必填 | 说明 |
|---|---|---|
| `line_id` | 是 | 构建线标识，`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`（同时作为产物目录名，防路径穿越） |
| `sha` | 是 | 提交 SHA，4–40 位十六进制，支持缩写（如 `d07cfde82395`） |
| `path` | 否 | 仓内组件目录，如 `components/web-console`；空/`.`/`/` 表示整个单体仓。拒绝 `..` 与 NUL |
| `delay_seconds` | 否 | 测试/演示旋钮，0–300，默认 0；worker 开始处理前休眠，用于确定性制造乱序完成（服务端再按 `MAX_DELAY_SECONDS` 默认 60 夹紧） |
| `request_id` | 否 | 同线幂等键；重复提交返回已存在作业 |
| `wait` / `wait_timeout` | 否 | `true` 时请求同步等待作业终态（默认最多 120s），终态返回 200，超时仍返回 202 |

字段别名：`line`/`build_line`/`buildLine`/`lineId`；`commit`/`commit_sha`/`commitId`/`revision`；`directory`/`dir`/`target_path`/`component`/`subdir`/`folder`；`delay`；`requestId`/`idempotency_key`。

响应：`202 Accepted`，作业对象（含 `id`/`job_id`、`line_id`、`seq`、`status`、`stage`、`events`）。

作业状态机：`queued → running（stage: ensure-cache/resolve-sha/collect-objects/backfill-blobs/build-artifact/offline-trial/package）→ succeeded | failed | superseded`。

### 其他端点

| 方法与路径 | 说明 |
|---|---|
| `GET /healthz`（`/health`） | 服务、缓存状态/过滤类型/对象计数、配置 |
| `GET /api/v1/jobs?line_id=&limit=` | 作业列表（新→旧） |
| `GET /api/v1/jobs/{job_id}` | 作业详情（含 `result`、`error`、`error_trace`、`events`） |
| `GET /api/v1/jobs/{job_id}/download`（`/artifact`） | 下载该作业 tar.gz（无产物时 409） |
| `GET /api/v1/lines` | 所有构建线及其现行指针 |
| `GET /api/v1/lines/{line_id}/current` | 该线当前已发布副本元数据（无则 404） |
| `GET /api/v1/lines/{line_id}/current/download` | 下载现行副本 tar.gz |
| `GET /docs` | FastAPI 交互式 OpenAPI（实测 27 个路由路径） |

调用示例（`scripts/sample_api_requests.sh` 为可运行完整版）：

```bash
curl -sS http://localhost:8080/healthz

curl -sS -X POST http://localhost:8080/api/v1/prepare \
  -H 'Content-Type: application/json' \
  -d '{"line_id":"demo-web-console",
       "sha":"d07cfde823953cfbac1116bac2111f43ad7efbe9",
       "path":"components/web-console"}'

curl -sS http://localhost:8080/api/v1/jobs/<job_id>
curl -sS -L -o current.tar.gz \
  http://localhost:8080/api/v1/lines/demo-web-console/current/download
```

---

## 6. 随附本地源仓与样例数据

`scripts/create_sample_repo.sh` 生成（并已在交付的 `source-repo/` 中生成，固定作者日期使 SHA 可复现）：

- 3 个提交：`03f71b9…`（初始布局）→ `c196a51…`（web-console 健康端点 + shared-common v2）→ `d07cfde…`（agent 2.0、pipeline 配置，打标签 `v1.0.0`）；
- 3 个组件：`components/web-console`（6 个目标条目，含 `bin/build.sh` 755、内部符号链接 `bin/run -> build.sh`、指向组件外 `../../libs/common/README.md` 的跨目录符号链接 `link-common`）、`components/agent`（含 `bin/run.sh` 755 与 `runner-link`）、`components/data-pipeline`（含文件名带空格的 `config/production settings.yaml`）；
- 仓级可执行脚本 `tools/ci-check.sh`、共享库 `libs/common`（作为跨目录符号链接目标，验证稀疏 cone/精确模式下链接本身保留）。

样例脚本使用动态解析的 `HEAD` / `HEAD~1` SHA，不硬编码，因此重建源仓后仍可运行。

---

## 7. 关键正确性机制

1. **受理序号与发布 CAS（乱序覆盖防护）**：`Store.create_job` 在锁内为每线 `next_seq += 1`；`Store.publish` 仅当 `line.current` 为空或其 `seq < 本作业 seq` 时才发布，否则把作业置 `superseded`。因此 A(seq1, 慢) 晚于 B(seq2, 快且已发布) 完成时，A 的发布被拒绝，`current` 仍指向 B。失败作业不触碰指针，天然实现“失败沿用现行副本”。
2. **现行副本在线可用**：下载端点直接读 `lines.json` 中指针指向的归档；新版作业的全部构建/试验/打包都在私有作业目录完成，发布是一次 JSON 原子替换 + `os.replace` 原子切换 `current` 符号链接。
3. **离线独立性双保险**：产物仓库无 remote、无 alternates，对象闭包完整覆盖目标稀疏检出所需 commit/tree/blob；服务端在发布前复制产物、清空工作树、以 `env -i` + `GIT_CONFIG_GLOBAL=/dev/null` + `GIT_NO_LAZY_FETCH=1` 重跑检出并逐文件校验；交付 tarball 后自测又在解压目录上重复同一离线试验。
4. **并发安全**：Store 用 `threading.RLock` + tmp/`os.replace` 原子写 JSON；缓存引导/同步用进程内 `RLock` 串行化，避免 4 个 worker 同时 `git fetch` 争锁；作业线程池与 FastAPI 同步端点线程池分离。
5. **可观测**：每个作业记录 `stage` 事件流、`result`（统计/归档哈希/URL）、失败时 `error` 与 `error_trace`；服务日志带 `job=<id> stage=…`；健康检查暴露缓存状态。
6. **重启持久化**：作业与线指针落盘；重启后缓存复用（`status=reused`），自测 T6 验证排序结果、superseded 记录、归档下载均存活。
7. **SHA 解析兜底**：任务开始的每作业缓存同步覆盖所有分支尖；若调用方给出的 SHA 不在本地对象库（如游离提交），`resolve_commit` 会再执行 `git fetch --filter=blob:none --no-tags origin <sha>` 只补该提交与树，随后继续按路径补 blob（已用“源仓副本中的游离提交 + 全新缓存”实测：fetch rc=0、提交/树可取、其新文件 blob 仍被过滤）。

---

## 8. 实测结果（本环境真实执行）

环境：Linux 7.0 / bash 5.2 / git 2.39.5 / Python 3.11.2；PyPI 可达；**无 Docker 守护进程、无 sudo/root**。

### 8.1 端到端自测 `bash scripts/self_test.sh`

最终一次（日志：`docs/selftest-final.log`）：

```
SELF-TEST SUMMARY: 106/106 checks passed
SELF-TEST RESULT: PASS   （退出码 0）
```

覆盖：

- **T1** 健康检查；缓存 `created`、`partial_clone_filter=blob:none`、对象 `{commit:3, tree:29}` 且 **blob=0**（真实部分克隆）。
- **T2** 提交 `components/web-console@HEAD` → 202 → 轮询 succeeded；回源 `requested=8 fetched=8 pack_bytes=631`；产物统计 `files=6 symlinks=2 executables=1 objects_packed=23`；服务端离线试验通过；current 指针/SHA 正确；下载归档 sha256 与响应头/指针一致；解包后断言 HEAD=原 SHA、稀疏模式覆盖目标、无 remote/alternates、8 个条目内容与源仓 blob 逐字节一致、`build.sh` 模式 755、两个符号链接目标字节一致；再复制、清空工作树、净化环境离线重检出成功且位/链接恢复。
- **T2b** 根路径 `/prepare` + `build_line/commit/directory` 别名成功；`wait=true` 同步返回 succeeded；作业列表按线过滤。
- **T3 回退**：先成功发布旧 SHA（HEAD~1 的 agent）；随后 40 个 0 的不存在 SHA 作业 `failed`、不存在目录作业 `failed`；线现行指针与归档 sha256 保持不变，现行归档仍可下载且哈希一致。
- **T4 新版在线切换**：同一线先有现行副本；提交带 2s 延迟的 HEAD agent 新版后立即下载，拿到的仍是旧 SHA 归档；新作业成功后 current 切到新 job/seq/SHA，新归档解包校验全部通过。
- **T5 乱序顺序**：A(seq1, `data-pipeline@HEAD~2`, delay 3s) 先受理；B(seq2, `web-console@HEAD`, 无延迟) 先成功发布；A 最终 `superseded/published=false`；current 始终是 B；A 的作业级归档仍返回 200；列表状态正确。
- **T6 重启**：同 DATA_DIR 重启 uvicorn 后，排序 current、A 的 superseded 记录、回退基线作业、current 下载均存活；缓存状态 `reused`。

### 8.2 单元测试 `PYTHONPATH=.pydeps:. python3 -m unittest tests.test_units -v`

```
Ran 7 tests in 0.087s — OK
```

覆盖路径规范化/拒绝 `..`、请求别名与校验、发布 CAS 两种情形（晚完成旧 seq 被拒；新 seq 失败时旧成功作业可发布）。

### 8.3 样例脚本与顺序演示（对常驻 8080 服务，全新 DATA_DIR）

- `bash scripts/sample_api_requests.sh` → **EXIT=0**（日志 `docs/sample-run.log`）：真实完成两次准备（HEAD 与 HEAD~1），下载、解包、执行位/符号链接/离线复检全部 `OK`，响应头 `x-artifact-sha256` 与文件一致。
- `python3 scripts/demo_ordering.py http://127.0.0.1:8080` → **EXIT=0**（日志 `docs/ordering-run.log`）：

```
A accepted: seq=1 (3s delay)
B accepted: seq=2
B terminal: succeeded published=True
Current published copy now: B (seq=2)
A terminal: superseded published=False
Current after A completes: B (seq=2)
ORDERING GUARANTEE VERIFIED
```

### 8.4 其他人工验证

- `docker compose -f docker-compose.yml config --quiet`（Docker CLI 29.10.1 + Compose v5.8.1 插件，从 download.docker.com 取得的官方 deb 解包运行）→ **rc=0**，渲染出只读绑定挂载 `./source-repo → /data/source-repo:ro`、命名卷、8080 端口、健康检查与全部环境变量。
- 缩写 SHA `d07cfde82395` + `commit_sha/dir` 别名 → 成功。
- 任意/游离 SHA 兜底：在源仓副本中制造不在任何分支上的新提交，全新 `blob:none` 缓存中该 SHA 对象数为 0；应用的 `resolve_commit` 原始 SHA 过滤 fetch 成功，且该提交新文件的 blob 未被拉取。
- `path=""` 根目录（全仓）→ 成功：16 普通文件 + 3 符号链接 + 3 可执行（共 19 个 blob）；因缓存已被先前作业预热，仅补取 5 个缺失 blob（`requested=5 fetched=5`），体现跨作业缓存复用与“只补缺失”。
- `GET /openapi.json` → 27 个路径，三套前缀与下载别名齐备。
- 开发前在 `/tmp` 用独立原型验证了全部 Git 机制（部分克隆过滤生效、pack 流补 blob、最小对象集、tar 解包离线恢复），原型结论直接固化进 `app/gitops.py`。

---

## 9. 交付前核对

- 改动均在 `/workspace` 工作树（该目录本身是初始空提交的 Git 仓；本次未执行 commit，按要求保留为工作区交付）。
- `bash -n` 校验全部 shell 脚本；`python3 -m py_compile` 校验全部 Python 文件；单元测试与 106 项端到端自测通过。
- `.gitignore` 忽略 `.pydeps/`、`.runtime*/`、`.demo-artifacts/`、`__pycache__`；`.dockerignore` 排除依赖目录与本地运行数据；Docker 构建只 `COPY requirements.txt` 与 `app/`。
- 实测用的临时服务进程已停止，8080 端口已释放；`docs/` 留存三份原始实测日志。

---

## 10. 待完成项 / 已知限制

1. **未在本沙箱实际构建/运行容器**：环境无 Docker 守护进程且无 root（无法安装/启动 dockerd）。已完成 Compose 配置静态校验与同版本原生全流程实测；评审环境 `docker compose up --build` 为首要复现路径，若构建期 PyPI 不可达需配置内网 pip 镜像（可在 Dockerfile 增加 `PIP_INDEX_URL` 构建参数）。
2. **单进程状态存储**：`jobs.json/lines.json` + 线程池面向单副本部署（Compose 默认 `uvicorn` 单进程）。若要多副本/多 worker 高可用，需把 Store 换成 SQLite/Postgres/Redis，并把产物放到共享卷或对象存储；序号 CAS 逻辑可直接迁移。
3. **产物保留策略**：每个作业的 `repo/` 与 tar.gz 目前持久保留在命名卷中，未做 TTL/容量 GC；长期运行需加清理任务（现行指针引用的作业不可删）。
4. **源仓形态**：默认面向本地 `file://` 源仓（隔离网场景）。`SOURCE_URL` 可改为远端 http/ssh，但凭据/SSH known_hosts 需通过 Compose 挂载或环境注入；未内置鉴权（假设内网可信）。
5. **Git LFS / 子模块**：样例与实现覆盖普通文件、可执行位、符号链接；遇到 gitlink（子模块）条目会跳过并在统计中不计入；若源仓使用 Git LFS，需在镜像安装 `git-lfs` 并在回源/产物步骤启用 LFS smudge（当前 Dockerfile 未装）。
6. **路径最小化的附带现象**：产物刻意不含路径外 blob，因此在产物仓库内对被排除的兄弟路径执行 `git fsck`/全量 `git checkout` 会报缺失对象（目标稀疏检出本身 rc=0 且校验全过）。若构建线希望产物成为“任意操作都 fsck 干净”的完整单提交快照，可增加“全量 blob 模式”开关（代价是失去按路径最小化回源）。
7. **测试旋钮**：`delay_seconds` 与 `wait` 字段对所有调用方开放，用于确定性演示乱序/同步语义；生产若不希望调用方制造延迟，可在网关层剥离或加环境开关。
8. 样例源仓为演示数据；接入真实单体仓时，把 `SOURCE_REPO` 指向真实仓（或把 `source-repo/` 替换为真实仓的只读挂载），API 与流程无需改动；建议真实仓预先配置 `uploadpack.allowFilter=true`（或依赖服务注入的 `GIT_CONFIG_*`）。

---

## 附：环境变量

| 变量 | 默认 | 作用 |
|---|---|---|
| `APP_HOST` / `APP_PORT` | `0.0.0.0` / `8080` | 监听地址 |
| `DATA_DIR` | `/data` | 状态/缓存/产物根目录 |
| `SOURCE_REPO` | `$DATA_DIR/source-repo` | 本地源仓路径 |
| `SOURCE_URL` | `file://$SOURCE_REPO` | 缓存 origin（可指远端） |
| `WORKER_CONCURRENCY` | `4` | 并发准备线程数（乱序完成需要 >1） |
| `GIT_TIMEOUT_SECONDS` | `600` | 单条 git 命令超时 |
| `MAX_DELAY_SECONDS` | `60` | 请求 `delay_seconds` 的服务端夹紧上限 |
| `SYNC_CACHE_ON_START` | `1` | 启动/每任务是否 `git fetch --filter=blob:none` 同步 |
| `ARCHIVE_COMPRESS_LEVEL` | `6` | tar.gz 压缩级别 |
| `LOG_LEVEL` | `INFO` | 日志级别 |
