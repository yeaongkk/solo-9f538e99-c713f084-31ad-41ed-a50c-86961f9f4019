# 冷库录像字节取回台（Cold-Store Video Retrieval）

排障场景：从冷库中取一段**录像的原始字节**。冷库盘上的数据片已覆盖整段录像，
因此**新归档（v2）只保存条带片与校验资料，不再保存整份录像副本**：

- 每条带含 **2 份数据片 + 1 份 XOR 校验片**（片长 64 KiB，12 条带，逻辑录像 1.5 MiB）；
- 每片带 **SHA-256 侧车摘要**，`manifest.json` 是片级权威摘要源；
- `chunks.json` 保存按**原录像全局位置锚定**的 384 个 4 KiB 分块 SHA-256，
  作为新归档**终验依据**：区间起止点可以落在片内/分块内部；
- 即使各片都验过，终验仍按原录像位置核对待下载字节，拦住拼接错序/错位；
  依据缺失或终验不符 → 任务失败且不可下载；
- 坏片可在额度内用 XOR 重建（重建片同样验摘要，读片计数规则不变）；
- 时限内取齐并通过终验的任务才开放下载；迟到的片不能让失败请求恢复可下载。

同时兼容**旧归档（v1）**：若归档目录含 `sample_video.bin` 与
`cold-video-stripes-v1` 清单，终验自动改用“原录像对应区间逐字节比对”。

Flask 网页支持填写字节区间、取回时限、读片次数上限，可对任意一片
**加延迟**、**模拟损坏**，或注入**拼接错序/错位**来演示终验拦截。

## 一条命令启动（Docker Compose，主路径）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

- 容器内监听 `8000`，宿主机映射 `8080`；镜像构建时执行
  `python -m app.archive_builder --root /app/archive --layout shardonly`，
  生成**无整份录像副本**的 v2 只读归档（36 片 + 36 侧车 + `chunks.json` 384 块），
  并以 `test ! -e sample_video.bin` 强制确认没有录像副本。
- 健康检查：`curl http://localhost:8080/api/health`
  （返回 `final_verify_mode:"chunk_digests", video_copy:false`）。
- 端到端自测（宿主机有 Python 3 即可，仅用标准库；v2 归档 60 项断言）：

```bash
python3 scripts/selftest.py http://localhost:8080
```

页面上的六个一键预设分别对应：跨条带读取、**片内截取（端点落片内）**、
坏片重建、**错拼拦截（终验失败）**、限额失败、超时+迟到片。

> 本交付沙箱无 Docker 运行时（无 docker 二进制/daemon、无权限），Compose 未在
> 沙箱内实跑；已用与 Dockerfile 完全相同的 gunicorn 参数分别对 v2/v1 归档
> 完成全部 HTTP 实测，详见 [DELIVERY.md](DELIVERY.md)。

## 本地裸跑（无 Docker 时）

```bash
python3 -m pip install -r requirements.txt   # 沙箱中可用 get-pip + --user
# 默认生成新布局 v2（仅条带片 + chunks.json，无 sample_video.bin）
python3 -m app.archive_builder --root archive
# 若要复现旧归档 v1（含整份录像，用于旧路径兼容验证）：
python3 -m app.archive_builder --root archive-legacy --layout legacy

ARCHIVE_DIR=/path/to/archive python3 -m gunicorn \
    --worker-class gthread --workers 1 --threads 16 \
    --bind 127.0.0.1:8080 --timeout 120 app.main:app
# 或开发模式：python3 -m app.main （默认 8000 端口）

python3 -m unittest discover -s tests -v        # 引擎/终验/HTTP 单测（22 项）
python3 scripts/selftest.py http://127.0.0.1:8080   # HTTP 全链路：v2 60 断言 / v1 54 断言
```

## 两代归档与终验路径

| 归档 | 清单格式 | 整份录像 | 终验方式 |
| --- | --- | --- | --- |
| 新 v2（默认，Docker 镜像） | `cold-video-stripes-v2-shardonly` | **无** | 本次取回的已验片（含 XOR 重建片）+ `chunks.json` 位置分块摘要：逐块验摘要并比对下载字节的位置拼接 |
| 旧 v1（`archive/` 基线夹具） | `cold-video-stripes-v1` | 有 `sample_video.bin` | 与原录像对应区间逐字节比对 |

终验结果随任务 JSON 返回（`job.final_verify`）：`ok / mode / basis /
blocks_checked / bytes_hashed / actual_sha256 / reference_sha256 / reason / message`，
任务页有专门的“终验”卡片；失败原因新增 `final_verify_failed`（位置不符）与
`verify_basis_missing`（依据缺失），均不可下载（下载路由对非 `ready` 一律 409）。

## 主要接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 取回表单 + 六个预设 + 最近任务（含终验状态列） |
| GET | `/archive` | 全部条带/分片摘要 + 384 个位置分块摘要 |
| POST | `/submit` | 表单提交，303 跳转任务页 |
| POST | `/api/jobs` | JSON 创建任务 `{start,end,time_limit,max_reads,delay_ref,delay_ms,corrupt_ref,stitch_fault}` |
| GET | `/jobs/<id>` | 任务状态页（服务端首屏快照 + 0.6s 轮询渲染） |
| GET | `/api/jobs/<id>` | 任务 JSON：状态、账本、重建、**终验记录**、计数、用时、结果摘要 |
| GET | `/jobs/<id>/download` | 仅 `ready` 可下载，否则 409 |
| GET | `/api/archive` / `/api/health` | 归档几何、格式、终验模式、分块摘要 / 健康检查 |

`stitch_fault` 取值：`""`/`none`（正常）、`swap`（交换前两个拼接位片来源，模拟错序）、
`shift`（首段落点平移 16 字节，模拟错位）；仅作用于该任务组装路径，不改落盘文件。

## 目录

```
app/
  archive_builder.py   确定性录像生成 + v2/v1 归档构建（条带、XOR、侧车、chunks.json）
  storage.py           只读访问、故障注入读、双格式识别、位置终验 FinalCheck
  engine.py            参数校验（含 stitch_fault）、计划/组装、Job 状态机、时限/额度/重建/迟到
  main.py              Flask 路由、API（含终验元数据/分块摘要）、下载闸门
  templates/ static/   中文取回页、任务页（终验卡片）、摘要页与轮询脚本
scripts/
  build_archive.py     归档生成 CLI 包装
  selftest.py          HTTP 端到端自测（v2 60 断言 / v1 54 断言，纯标准库）
tests/
  test_engine.py       旧 v1 路径引擎单测（7 项）
  test_shardonly.py    v2 专项：片内截取/单块短区间/错拼拦截/依据缺失/重建/Web 闸门（15 项）
Dockerfile docker-compose.yml requirements.txt
DELIVERY.md            交付说明 / 需求对照 / 实测结果 / 待补项
```

详细设计与本轮实测数据见 **[DELIVERY.md](DELIVERY.md)**。
