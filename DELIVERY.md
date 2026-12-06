# 交付说明：冷库录像字节取回台（第二轮：无整份副本的新归档 + 位置终验）

- 本轮日期：2026-12-06；首轮交付日期：2026-12-05（基线提交 `3169c3f` "initial: platform archive"）
- 工作目录：`/workspace`（git 仓库；本沙箱索引为空，基线 102 个树文件全部在工作区，本轮改动均为工作区修改/新增，**未代为 git commit**）
- 主启动方式（题目要求）：`docker compose up --build` → 浏览器 <http://localhost:8080>
- 本机等价实测启动（本沙箱无 Docker，见第 5 节如实说明）：
  ```bash
  ARCHIVE_DIR=/workspace/var/archive-shardonly \
  python3 -m gunicorn --chdir /workspace --worker-class gthread --workers 1 \
      --threads 16 --bind 127.0.0.1:8080 --timeout 120 app.main:app
  python3 scripts/selftest.py http://127.0.0.1:8080   # 60 通过 / 0 失败
  ```

---

## 1. 本轮需求对照（题目原文要点 → 实现 → 实测）

| 题目要求 | 实现 | 实测证据 |
| --- | --- | --- |
| 冷库盘数据片已覆盖整段录像；**新归档只存条带片和校验资料，省去整份录像副本** | `archive_builder` 新增 `layout="shardonly"`（**新默认**，manifest `cold-video-stripes-v2-shardonly`）：构建时在内存生成确定性录像以切条带/算摘要，但**不写 `sample_video.bin`**；若目标目录残留旧副本会删除；Dockerfile 构建命令加 `--layout shardonly` 并 `test ! -e /app/archive/sample_video.bin` 强制 | 新归档目录仅 `manifest.json`、`chunks.json(+.sha256)`、`shards/`（36 片 + 36 侧车）；`test -e sample_video.bin` 为否；`/api/health` 报 `video_copy:false`；selftest G8 通过 |
| 取回区间起止点可以落在片内 | `build_plan` 早已按片计算 `req_lo/req_hi` 片内偏移；本轮把组装重构为 `CopyOp` 有序拷贝并新增**片内截取预设** `[65536+1234, 458752-777)=[66770,457975)`（首尾点同时落在 64KiB 片与 4KiB 分块内部） | 单测 `test_intra_shard_endpoints_match_video_oracle` 与确定性录像生成器逐字节相等；HTTP G1–G7 全过：6 读、长度 391205=6×65536−2011、下载 SHA 与结果一致、94 个完整块被 selftest 用 chunks 摘要独立复核 |
| 即使各片都验过，终验也要**按原录像位置**核对待下载字节，拦住拼接错序或错位 | 新增 `Archive.final_verify` / `FinalCheck`：v2 用 `chunks.json` 位置锚定分块，从**本次取回的已验片**按几何定位取出覆盖块→逐块 SHA-256 对摘要→拼出规范区间→与 `result_bytes` 逐字节比对；任一不符即 `final_verify_failed`。新增组装层故障注入 `stitch_fault=swap/shift` 供页面演示 | F1–F6：swap/shift 任务 6 片记录全部 `ok/digest_ok=true`，任务仍 `failed/final_verify_failed`，下载 409；引擎单测 `test_swap_order_intercepted...`、`test_shift_misalignment_intercepted`、`test_direct_verifier_rejects_tampered_result` 全过 |
| 可用整片摘要，也可保存更细分块摘要以减少短区间终验处理字节 | 采用**更细分块摘要**：`chunks.json`，`chunk_size=4096`（整除片长 64KiB），384 块覆盖 1.5 MiB，每条 `{index,offset,size,sha256}`，附 `chunks.json.sha256` 侧车；终验只哈希区间相交块（含边界整块），并在任务 JSON 回传 `blocks_checked/bytes_hashed` | 片内短区间 G：终验 96 块 / 393216 B（区间 391205 B，仅多两个边界块）；单测小几何（片 1024/块 256）精确断言块数与哈希字节数；坏片重建单片区间终验 16 块/65536 B |
| **校验依据缺失或终验不符 → 任务失败且不可下载** | 依据缺失（`chunks.json` 不存在/JSON 损坏/条目缺块/摘要长度非法）→ `verify_basis_missing`；块摘要不符或位置拼接不一致 → `final_verify_failed`；`Job` 状态机终态化，下载路由仍只认 `ready` 且持有结果字节，否则 409 | 单测 `test_missing_chunks_basis_fails_job`、`test_malformed_chunks_basis_fails_closed`、`test_corrupt_chunks_basis_fails_job`（篡改首块摘要→`first_bad_block=0`）全过；HTTP F5/F6 下载 409；既有 C/D 的 409 语义保持 |
| **新归档终验只用本次取回已获得的片和校验资料；原读片计数与 XOR 重建规则继续适用** | v2 终验的片集合 `verified` 正是本任务读出并验过的原片 + XOR 重建片（修复配料片也在其中）；代码路径不打开任何录像文件（`video_path=None`）；`begin_read` 发出即计数、坏片 `_repair_stripe` 用同条带另两片 XOR、重建后对清单摘要的逻辑**未改** | v2 上 B 场景 HTTP B1–B7 与单测 `test_corrupt_data_shard_rebuilt_with_chunk_final_verify`：`5:data0` 损坏→3 读（坏片+`5:data1`+`5:parity`）→1 重建摘要通过→chunk 终验 16 块通过→下载字节等于清单 `5:data0` 摘要 `21a36862…` |
| 只有时限内取齐并通过终验才开放下载 | 编排顺序不变：硬截止 `deadline` + 发读前/`future.result(timeout)` 双检查；组装后必须 `final_verify.ok` 才 `job.succeed`；`succeed` 遇 failed 幂等返回；下载闸门实时查状态 | 既有 D（2s 延迟/1s 时限）D1–D8 全过（超时、迟到标记、计数不增、两次下载 409）；C 限额 C1–C6 全过；F 错拼终验失败同样 409 |
| **旧归档用原录像对应区间终验** | `Archive` 按 manifest `format/final_verify_mode` 自动分流：v1（`cold-video-stripes-v1` + `sample_video.bin`）走 `_final_verify_source_video`，与原片区间逐字节比对（保留旧字段 `source_slice_sha256/match_source` 契约） | 对基线 `archive/`（v1，含 1.5 MiB 录像）起 :8081 服务跑同一 selftest：**54 通过 / 0 失败**（v2 专属 G6–G8/A10 自动跳过，G0 块对齐子句按 C=0 跳过）；v1 任务页新终验卡片显示“旧归档原录像区间” |
| **用 Docker Compose 启动，从原取回页演示无整份副本也能取回** | Compose/Dockerfile 不变端口与模型，构建期改为产出 v2；首页（原取回页）新增“归档布局”状态（有无副本/终验方式/分块数）、第④组拼接故障注入与两个新预设按钮；任务页新增“终验”卡片（服务端首屏快照 + `job.js` 轮询渲染）；`/archive` 页新增 384 块摘要表 | 本沙箱无 Docker（见第 5 节），改用**与 Dockerfile CMD 完全相同的 gunicorn 参数**起 v2 栈：HTTP 60/60；并用 urllib 模拟浏览器 `POST /submit` 走原表单：`intra` 预设 303→任务页首屏含终验卡片与“起止点落片内”；`stitch` 预设 303→失败首屏含 `verify-bad`/“终验位置核对不符”/“暂不可下载”，API 下载 409；首页/摘要页新控件断言全在 |
| 收尾核对实际改动 + 自测三场景 + 说明功能/实测/待补 | 见第 4、6、7 节；本文档即收尾说明 | 22 项单测 OK；v2 HTTP 60/60；v1 HTTP 54/54；编译/JS/YAML 校验通过 |

## 2. 做成的功能（本轮代码变化）

### 2.1 新归档格式 v2：`app/archive_builder.py`

- 新增常量 `FORMAT_V2 = "cold-video-stripes-v2-shardonly"`、`LAYOUT_SHARDONLY/LEGACY`、
  `DEFAULT_CHUNK_SIZE=4096`；`build_archive(..., layout="shardonly", chunk_size=None)`。
- `shardonly`（默认）：确定性生成录像仅用于切分；写出 12×(data0/data1/parity) 共 36 片、
  36 份 `.sha256` 侧车、`chunks.json`（384 个位置块摘要）+ `chunks.json.sha256`、
  `manifest.json`（含 `layout/final_verify_mode:"chunk_digests"/video_file:null/
  chunk_digest_file/chunk_size/chunk_count`，仍记录整段录像 SHA-256 作为摘要值）；
  **不写且清理残留 `sample_video.bin`**。所有产物 chmod 0444。
- `legacy`：首轮布局原样保留（写 `sample_video.bin`，manifest v1 + `final_verify_mode:"source_video"`），
  同时也生成 `chunks.json`（向前兼容的额外资料）。
- CLI 新增 `--layout {shardonly,legacy}`、`--chunk-size`；`ensure_archive` 对缺失清单的
  空目录默认自动构建 v2（已实测）。

### 2.2 只读层与终验：`app/storage.py`

- `Archive` 自动识别两代格式：`format/layout/final_verify_mode`、`video_path`（v2 为 `None`）、
  `has_video_copy`；加载并严格校验 `chunks.json`（结构/hex/索引去重），任何解析失败置
  `chunk_basis=None` + `chunk_basis_error`，**应用仍可启动但终验 fail-closed**。
- 新增 `FinalCheck`（`ok/mode/reason/message/basis/blocks_checked/bytes_hashed/
  actual_sha256/reference_sha256/first_bad_block/to_dict`）与
  `Archive.final_verify(start,end,result_bytes,verified)`：
  - `source_video`：缺录像/读失败 → `verify_basis_missing`；字节不等 → `final_verify_failed`；
    相等 → ok（`bytes_hashed=区间长度`）。
  - `chunk_digests`：依据缺失/条目缺失/终验所需片不在本次 `verified` → `verify_basis_missing`；
    逐块按全局偏移定位 `stripe//stripe_size` 与 `data{k}`（`chunk_size` 整除片长，块不跨片），
    从本次取回的已验片切出整块算 SHA-256 对 `chunks.json`；再把各块与区间的交集拼成规范
    区间字节，与 `result_bytes` 逐字节比对。错序/错位（片摘要全对但拼接位置错）在最后一步被拦。
- 旧 `read_source_slice/source_slice_digest` 保留，仅 v1 路径调用。

### 2.3 编排引擎：`app/engine.py`

- `RetrievalParams` 新增 `stitch_fault: Optional[str]`（校验 `"" / none / swap / shift`，
  非法值 400）；`asdict` 自动带入任务 JSON。
- 新增 `CopyOp`、`build_copy_ops(params,archive,plans)`（统一推导每个拷贝的
  结果缓冲区 `dst`、片内 `src_lo`、`length`，首尾片支持子段）与
  `assemble_result(...,stitch_fault)`：
  - `swap`：前两个拷贝位互换**片来源**（目标坐标不变 → 典型拼接错序；等长/不等长均安全，
    所有数据片等长）；
  - `shift`：首个拷贝落点 `+16` 字节并做边界裁剪（典型片内错位）。
  注入只影响该任务内存中的组装，不触盘。
- `Job` 新增 `final_verify` 记录（`set_final_verify`、`to_dict` 附带中文 `reason_label`）；
  `succeed(...,final_verify)` 的 `result` 保留 `source_slice_sha256/match_source` 旧契约，
  新增 `verify_mode/position_blocks/final_bytes_hashed`。
- `_execute` 尾部改为：`assemble_result` → `archive.final_verify` → 不通过则
  `fail(check.reason, check.message)`（新原因码 `final_verify_failed` /
  `verify_basis_missing` 已入 `REASON_LABELS`），通过才 `succeed`。
- **未改动**：`begin_read` 锁内计数原子性、线程池与超时/late_ignored 语义、
  `_repair_stripe` 的“另一片数据 + parity → XOR → 重建摘要对清单”规则与修复读占额度。

### 2.4 Web 与前端

- `app/main.py`：`/api/health` 增加 `format/layout/final_verify_mode/video_copy/
  chunk_basis_present`；`/api/archive` 增加 `layout/final_verify_mode/video_file(可 null)/
  video_copy/chunk_size/chunk_count/chunk_basis_present/chunk_basis_error/chunks[]`。
  下载闸门逻辑不变（非 ready 409，ready 带 `X-Result-Sha256`）。
- `templates/index.html`：首页 hero 与侧栏按格式分支（v2 强调“无副本 + 分块终验”，
  v1 显示录像文件）；表单新增第④组“拼接故障注入”下拉；预设按钮 4→6（新增
  “片内截取（端点落片内）”“错拼拦截（终验失败）”）；最近任务表新增“终验”列与
  `stitch` 故障标签。
- `templates/archive.html`：新增“位置锚定分块摘要”卡片（几何说明 + `<details>` 内
  384 行粘性表头滚动表）；依据缺失时显示红色告警。
- `templates/partials/job_snapshot.html`：新增**终验卡片**（通过/失败标签、依据、
  块数、终验处理字节、注入标记、消息、双 SHA）；参数 chips 增加拼接故障与
  “起止点落片内/片边界对齐”（用 `archive.shard_size` 几何感知）；下载区文案按
  `verify_mode` 区分；宏改为 `snapshot(j, archive)`，`job.html` 同步传参。
- `static/job.js`：新增 `renderFinalVerify`，`renderAlert/renderDownload/renderParams`
  适配终验模式与 stitch chip；`static/app.js`：6 个预设（`intra` 用
  `K+1234 / 3S+K-777`，`stitch` 用 cross 区间 + `stitch_fault:"swap"`，所有预设显式
  清空 `stitch_fault`）；`style.css` 追加终验卡片/`chip-warn`/分块表样式。
- `Dockerfile`：构建注释与生成命令更新为显式 `--layout shardonly` 并断言无录像副本；
  `docker-compose.yml`、`requirements.txt` 本轮无需改动（仍为 `8080:8000`、
  `ARCHIVE_DIR=/app/archive`、Flask 3.0.3 / gunicorn 23.0.0）。

### 2.5 测试与自测

- `tests/test_engine.py`：既有 7 项全部保留，测试基类显式构建 `layout="legacy"`
  （继续覆盖旧归档原片区间终验）。
- 新增 `tests/test_shardonly.py`（15 项）：v2 布局断言、片内端点对确定性预言机、
  跨片对齐、**单块短区间终验粒度**、stitch 参数校验、swap/shift/直接篡改终验拦截、
  chunks 缺失/损坏/畸形 fail-closed、v2 坏片 XOR 重建、Flask test client 的
  health/archive/页面/片内下载字节/错拼 409/表单 303 首屏。
- `scripts/selftest.py`：从 40 项扩到**格式自适应**套件——v2 下 60 项、v1 下 54 项；
  新增 [0] 格式/无副本/分块依据检查、A9/A10（终验记录块数 + 用 chunks 摘要独立
  逐块复核下载字节）、[F] 错拼 swap/shift 拦截与 409、[G] 片内截取 G0–G8
  （含完整块独立复核与无副本元数据断言）。纯标准库，可对任意 BASE_URL 运行。

## 3. 复现命令

```bash
# 主路径（有 Docker 的环境）
docker compose up --build
python3 scripts/selftest.py http://localhost:8080          # 镜像内为 v2，预期 60/0

# 本机裸跑 v2（本轮实测路径，gunicorn 参数与 Dockerfile CMD 一致）
python3 -m pip install -r requirements.txt                  # 本轮沙箱用 get-pip --user 引导
python3 -m app.archive_builder --root var/archive-shardonly --layout shardonly
ARCHIVE_DIR=$PWD/var/archive-shardonly python3 -m gunicorn \
  --chdir /workspace --worker-class gthread --workers 1 --threads 16 \
  --bind 127.0.0.1:8080 --timeout 120 app.main:app
python3 scripts/selftest.py http://127.0.0.1:8080           # 60 通过 / 0 失败

# 旧归档兼容路径（仓库基线 archive/ 即 v1）
ARCHIVE_DIR=/workspace/archive python3 -m gunicorn ... --bind 127.0.0.1:8081 ...
python3 scripts/selftest.py http://127.0.0.1:8081           # 54 通过 / 0 失败

python3 -m unittest discover -s tests -v                    # 22 tests OK
python3 -m compileall -q app scripts tests
node --check app/static/job.js && node --check app/static/app.js
```

## 4. 实测结果（本沙箱，2026-12-06 11:00–11:20 UTC）

**环境如实记录**：Linux 7.0.0-44-generic x86_64，`/usr/bin/python3` 3.11.2；
系统无 pip/ensurepip（PEP 668），经 `https://bootstrap.pypa.io/get-pip.py`
（下载到独立 `/tmp/pip-bootstrap`）以 `--user --break-system-packages` 装得 pip 26.3，
再按 `requirements.txt` 安装 Flask 3.0.3、gunicorn 23.0.0，并装 PyYAML 6.0.4。
**没有 docker/podman/nerdctl 二进制、没有 `/var/run/docker.sock`、
`CapEff=0`、`unshare -Urm` 被拒（Operation not permitted）**，故 Compose 无法在
本沙箱实跑；Compose YAML 经 PyYAML 结构核对、Dockerfile CMD 经 JSON 解析核对，
服务以 Dockerfile 中完全相同的 gunicorn 参数（gthread/1 worker/16 threads/
timeout 120）本机实测。

### 4.1 单元测试：22/22 OK

```
$ python3 -m unittest discover -s tests
Ran 22 tests in 0.757s
OK
```

其中首轮 7 项（legacy 路径：跨 6 片序列与字节一致、坏片 3 读重建、限额阻断修复、
限额低于原片数、0.1s 超时+400ms 迟到标记、参数校验、默认值）全部仍通过；
新增 15 项 v2/Web 测试全部通过（含“短区间落在单个 256B 块内只终验 1 块/256B”
的粒度断言；运行日志中可见 swap/shift 终验拦截的 warning，属预期）。

### 4.2 v2 归档构建与完整性

```
archive ready: root=/workspace/var/archive-shardonly layout=shardonly video=1572864B
  video_copy=no stripes=12 shards=36 chunks=384 chunk_size=4096
  final_verify=chunk_digests video_sha256=6143b882a549f613...
$ ls var/archive-shardonly            # chunks.json  chunks.json.sha256  manifest.json  shards
$ test -e var/archive-shardonly/sample_video.bin && echo BAD || echo "NO sample_video.bin (good)"
NO sample_video.bin (good)
$ cd var/archive-shardonly/shards && sha256sum -c *.sha256 | grep -c ': OK'
36 / 36
$ sha256sum -c chunks.json.sha256
chunks.json: OK
```

v2 的 `video_sha256=6143b882…` 与仓库基线 v1 `archive/manifest.json` 中整段录像摘要
**完全相同**（同一确定性生成器/几何/种子），证明两代归档的片与位置资料来自同一段录像。

### 4.3 HTTP 端到端（v2 无副本栈，:8080）：60 通过 / 0 失败，退出码 0

日志：`var/selftest-v2-final.log`。三个指定场景的任务级证据（同一轮证据脚本实跑）：

- **跨片截取（含片内端点）** 任务 `a83f9acc87cc`：`ready`，`reads_issued=6`，
  片序列 `[0:data1,1:data0,1:data1,2:data0,2:data1,3:data0]`，0 重建，6.3 ms；
  区间 `[66770,457975)` 长 391205 B；`final_verify={ok:true, mode:chunk_digests,
  basis:chunks.json, blocks_checked:96, bytes_hashed:393216}`；
  结果 SHA `5b939fdc681bea58…08078`；selftest G6 另用 chunks 摘要独立复核了
  区间内 **94 个完整 4KiB 块全部一致**，G5 下载 200 且 SHA 相同。
  （标准跨条带预设 A `[65536,458752)`：A1–A10 全过，下载 393216 B，
  A10 对 96 个对齐块逐块独立复核通过，用时约 9 ms。）
- **坏片重建** 任务 `c681356146d2`（`5:data0` 注入翻转）：`ready`，3 读，
  账本 `5:data0=digest_mismatch` → `5:data1=ok` → `5:parity=ok`，1 条 XOR 重建
  （公式 `5:data1 XOR 5:parity`，重建摘要==清单），12.8 ms；结果 65536 B
  SHA `21a36862000e5fc2…945f066` == `/api/archive` 中 `5:data0` 的清单摘要
  （B7）；chunk 终验 16 块/65536 B 通过。
- **错拼拦截** 任务 `9a7b262bde04`（`stitch_fault=swap`）：`failed/final_verify_failed`，
  6 次读取记录全部 `ok+digest_ok`（无重建），8.9 ms，无结果字节；
  `final_verify={ok:false, reason:final_verify_failed, mode:chunk_digests,
  blocks_checked:96, bytes_hashed:393216}`，消息“…与按录像位置锚定的 96 个分块
  拼接结果不一致：即使各片摘要均通过，仍判定为拼接错序或片内错位，终验拦截、禁止下载”；
  下载路由 HTTP 409（F5）。`shift` 错位任务 F6 同样 `final_verify_failed` + 409。
- 既有语义回归：C 限额（2 读、`quota`、409）、D 超时+迟到（1 读、约 1s 终态、
  2s 延迟读回填 `late_ignored`、计数不增、两次 409）、E 参数/404 共 20 项全过。

### 4.4 旧归档兼容栈（v1 `archive/`，:8081）：54 通过 / 0 失败，退出码 0

日志：`var/selftest-v1.log`。`/api/health` 报 `format=cold-video-stripes-v1,
final_verify_mode=source_video, video_copy=true`；同一 selftest 套件（自动跳过
v2 专属断言）A–G 全绿，其中 F/F2 错拼在旧路径下由“与 sample_video.bin 区间逐字节
比对”拦截（`final_verify.mode=source_video`），G 片内区间在旧路径下 G1–G5 通过
（终验 1 段 / 391205 B）。另实测 :8081 任务页首屏新终验卡片分别显示
“旧归档原录像区间 / verify-ok”与错拼任务的 `verify-bad` 拦截快照。

### 4.5 页面链路与工程核对

- 模拟浏览器表单（urllib 不跟随重定向）：`POST /submit` 六个新控件在 `/` 均存在
  （`data-preset="intra|stitch"`、`name="stitch_fault"`、“仅条带片”、“错拼拦截（终验失败）”
  等）；`intra` 提交 303→任务页 200，首屏含终验卡片、`verify-ok`、“位置分块摘要
  chunks.json”、“起止点落片内”、下载按钮“下载 391205 字节”；`stitch` 提交 303→
  首屏含 `verify-bad`、“终验位置核对不符（错序/错位）”、`swap` chip、“暂不可下载”；
  非法表单 400 且页面含“参数校验失败”。
- `GET /archive` 200 且渲染 384 行分块表（Flask test client 亦断言 200）。
- `python3 -m compileall app scripts tests` 通过；`node --check` 对
  `app/static/job.js`、`app/static/app.js` 通过（node v22.23.4）。
- CLI 包装器实测：`scripts/build_archive.py --root /tmp/wrapper-v2/arch
  --shard-size 4096 --stripes 2 --chunk-size 1024` → 6 片 + 16 块、无录像；
  `create_app(archive_dir=<空目录>)` 首次启动自动构建默认 v2（36 片、
  `chunk_digests`、`video_copy=false`）。
- `docker-compose.yml` 经 PyYAML 解析：服务 `cold-retrieval`、build context `.`、
  dockerfile `Dockerfile`、端口 `8080:8000`、`ARCHIVE_DIR=/app/archive`、健康检查
  CMD 正确；Dockerfile exec-form CMD JSON 解析为既定 gunicorn 命令；
  `.dockerignore` 仍排除本地 `archive/`、`var/`、`tests/`、`*.md` 与
  `scripts/selftest.py`，镜像内只含运行代码与构建期生成的 v2 归档。
- 两个 gunicorn 实例日志（`var/gunicorn-v2.log`、`var/gunicorn-v1.log`）
  `Traceback/ERROR/500` 计数均为 0。

## 5. Docker Compose 情况（如实）

本沙箱与首轮相同：**无任何容器运行时**（`docker`/`docker-compose`/`podman`/
`nerdctl`/`dockerd` 均不在 PATH，`/var/run/docker.sock` 不存在，容器能力集为空，
用户命名空间不可建），因此 `docker compose up --build` 无法在此环境实际执行。
已完成的等价验证：① Compose YAML 结构与健康检查配置核对；② Dockerfile 构建步骤
（含新增 `--layout shardonly` 与无副本断言）所用命令在本机以相同参数真实跑通；
③ 运行命令与 Dockerfile `CMD` 逐参数一致（仅绑定地址为 127.0.0.1 而非 0.0.0.0）；
④ 全部 HTTP/页面/自测在该等价栈上实测通过。**请在有 Docker 的环境执行一次**
`docker compose up --build && python3 scripts/selftest.py http://localhost:8080`
做最终签收，预期 v2 套件 60/0；镜像内 Python 3.12 与本地实测 3.11 的依赖兼容
（Flask 3.0.3 / gunicorn 23.0.0 均声明支持 3.12，代码全部带
`from __future__ import annotations`）。

## 6. 收尾核对：实际改动清单

- 基线提交 `3169c3f` 的 102 个树文件在工作区**全部存在、无丢失**；本轮修改
  11 个既有文件、新增 1 个测试文件、重写 `README.md`/`DELIVERY.md`；
  `docker-compose.yml`、`requirements.txt`、`app/__init__.py`、`error.html`、
  `status_badge.html`、`scripts/build_archive.py`、`app/static/style.css`
  （仅追加）等保持兼容。
- 相对基线的实质代码改动（`git show HEAD:<f>` 导出后逐文件 diff 的增删行）：
  `app/storage.py` +340/−5（双格式 + 终验）、`app/archive_builder.py` +173/−51
  （v2/chunks）、`app/engine.py` +146/−24（参数/组装/终验接线）、
  `scripts/selftest.py` +174/−2（F/G 与格式自适应）、
  `app/templates/index.html` +75/−21、`app/static/job.js` +46/−6、
  `app/templates/partials/job_snapshot.html` +44/−6、`app/static/app.js` +25/−8、
  `app/main.py` +14/−1、`Dockerfile` +6/−4、`tests/test_engine.py` +7/−1；
  新增 `tests/test_shardonly.py`（15 用例）。
- 运行期产物均在 gitignore 覆盖的 `var/`（含 `archive-shardonly/` 约 2.3 MiB 片、
  两份 gunicorn 日志、两份 selftest 日志）与 `/tmp`（pip 引导、wrapper 小归档、
  基线导出）；`__pycache__/` 已被忽略；仓库内被基线提交跟踪的旧 `archive/`
  （v1，含 `sample_video.bin`）**原样保留**，作为“旧归档用原录像区间终验”的
  可复现夹具；Docker 构建不使用它（`.dockerignore` 排除 `archive/`，镜像内自建 v2）。
- 安全面沿用首轮：任务 ID 为 `uuid4().hex` 内存键；片标识经 `ShardRef.parse` +
  清单双键校验；下载不接触以任务 ID 命名的文件；故障/拼接注入只在内存读/组装路径，
  不改落盘；模板动态文本经 Jinja 自动转义（`job.js` 另用 `esc()`）；无外部服务、
  无密钥。本轮新增的 `stitch_fault` 同样经白名单校验。
- 按惯例与题目“收尾核对”要求，**未执行 git commit**；需要的话可在有提交权限时
  按仓库规范提交（提交信息需带 Co-Authored-By 署名）。

## 7. 待补事项 / 已知限制

1. **Docker Compose 真实签收待在有 Docker 的环境完成**（本沙箱无运行时/权限）；
   建议命令与预期见第 5 节。若镜像构建或 Python 3.12 出现差异，以
   `docker compose up --build` 日志为准微调。
2. **任务状态仍仅在单进程内存**（刻意保持单 gunicorn worker + 16 线程）：容器重启
   任务与结果字节丢失；多副本/重启可查需把 `JobStore` 换 Redis/DB、结果字节落
   `var/jobs/<id>.bin` 或对象存储并让下载路由读盘。
3. **校验资料的信任边界**：`chunks.json`/`manifest.json` 是归档自带权威资料；
   当前运行时校验片侧车与 chunks 侧车的存在/内容，但未把 `chunks.json` 的摘要
   钉进 manifest 或做签名。威胁模型是冷库位腐/拼接故障而非恶意归档管理员；
   如需防篡改归档，可在 manifest 中加入 `chunks.json` 的 SHA-256（已有
   `chunks.json.sha256` 侧车可复用）并对 manifest 签名/离线保管根摘要。
4. **无认证/授权/CSRF/限流/审计**：定位内网排障工具，公网暴露前需补登录、
   CSRF token、速率限制与操作审计。
5. **故障模型每任务 1 延迟 + 1 损坏 + 1 拼接注入**（可组合）；UI 未提供多片同时
   故障选择（引擎对“修复配料片也坏”已有 `unrecoverable` 兜底与单测级覆盖）；
   坏片后直接 XOR 重建，无“原片重读一次”重试策略。
6. **超时放弃的读线程不可强杀**，会占共享读池直到物理读结束（已用终态+迟到标记+
   下载闸门保证语义正确并实测）；高并发可加有界队列与每任务隔离。
7. **前端未做真实浏览器自动化截图**：JS 通过 `node --check`，页面壳、服务端首屏
   快照、API 轮询数据结构与表单跳转均经 HTTP/Flask test client 验证；建议人工在
   浏览器点一遍六个预设，重点看任务页终验卡片与轮询接管。
8. 可选增强：下载 Range、Prometheus 指标（终验块数/终验失败/依据缺失计数）、
   任务列表分页与持久化、CI 中跑 `unittest` + `selftest`（可直接用
   `docker compose` 起栈或 Flask test client）。
