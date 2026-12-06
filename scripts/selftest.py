#!/usr/bin/env python3
"""冷库取回台端到端自测（仅用 Python 标准库）。

覆盖交付要求的核心场景 + 第二轮“无整份副本新归档”语义：

  A. 跨条带读取：区间跨越 4 个条带、恰好 6 个数据片，全部原片摘要通过，
     下载字节与任务结果摘要一致；并核对任务返回的终验记录
     （新归档=chunks.json 位置分块终验，旧归档=原片区间终验），
     新归档下还用 /api/archive 的分块摘要独立逐块复核下载字节。
  B. 坏片重建：仅取条带 5 的 data0，注入损坏 -> 原片摘要不符 ->
     补读 data1 + parity，XOR 重建并通过摘要；总实发 3 读。
  C. 限额失败：同场景把上限设为 2 -> 发出原片 + 1 片修复读后额度耗尽，
     任务 failed/quota，下载接口 409。
  D. 时限 + 迟到片：条带 7 data0 延迟 2s、时限 1s -> failed/timeout；
     等迟到读回填后，任务仍 failed、下载仍 409、读片数不再增加。
  E. 参数校验：非法区间 POST /api/jobs 返回 400。
  F. 错拼拦截：6 片全部摘要通过，但注入 swap 拼接错序 -> 位置终验
     final_verify_failed，任务 failed，下载 409；shift 错位同样拦截。
  G. 片内截取 + 无副本归档：起止点落在片内/分块内部的跨条带区间仍成功；
     新归档（v2）额外断言归档无 sample_video.bin、终验为 chunk_digests，
     并用分块摘要独立复核下载中所有完整块。

脚本对 v2（仅条带片）与 v1（旧归档含原录像）两种服务端格式都应通过：
新格式专属断言仅在 /api/archive 报告 final_verify_mode=chunk_digests 时执行。

用法：
    python3 scripts/selftest.py [BASE_URL]
    BASE_URL 也可用环境变量；默认 http://localhost:8080（docker compose 映射口）。
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Optional

BASE = os.environ.get("BASE_URL", sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080").rstrip("/")

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        FAILURES.append(f"{name} :: {detail}")
        print(f"  [FAIL] {name} -- {detail}")


def http_request(method: str, path: str, body: Optional[dict[str, Any]] = None,
                 timeout: float = 15.0) -> tuple[int, dict[str, str], bytes]:
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers or {}), exc.read()


def json_request(method: str, path: str, body: Optional[dict[str, Any]] = None,
                 timeout: float = 15.0) -> tuple[int, Any]:
    status, _headers, raw = http_request(method, path, body, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8")) if raw else None
    except json.JSONDecodeError:
        return status, {"_raw": raw[:300].decode("utf-8", "replace")}


def create_job(params: dict[str, Any]) -> str:
    status, payload = json_request("POST", "/api/jobs", params)
    if status != 201 or not payload.get("job_id"):
        raise RuntimeError(f"创建任务失败 HTTP {status}: {payload}")
    return payload["job_id"]


def wait_job(job_id: str, timeout_s: float = 30.0,
             terminal: tuple[str, ...] = ("ready", "failed")) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        status, job = json_request("GET", f"/api/jobs/{job_id}")
        if status != 200:
            raise RuntimeError(f"轮询任务失败 HTTP {status}: {job}")
        last = job
        if job.get("status") in terminal:
            return job
        time.sleep(0.2)
    raise AssertionError(f"任务 {job_id} 在 {timeout_s}s 内未终态，最后状态: {json.dumps(last, ensure_ascii=False)[:800]}")


def download(job_id: str) -> tuple[int, bytes, dict[str, str]]:
    status, headers, raw = http_request("GET", f"/jobs/{job_id}/download", timeout=20)
    return status, raw, headers


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def verify_download_against_chunks(dl: bytes, start: int, end: int,
                                   chunks_by_index: dict[int, dict[str, Any]],
                                   chunk_size: int) -> tuple[int, int, list[str]]:
    """用位置分块摘要独立复核下载字节。

    对区间内**完整覆盖**的分块（块区间完全包含于 [start,end)），直接从下载
    字节对应位置切出整块算 SHA-256 与清单比对；返回 (核对块数, 失败数, 明细)。
    首尾不完整块由服务端终验（用已验片重建整块）覆盖。
    """
    checked = 0
    failures: list[str] = []
    if chunk_size <= 0:
        return 0, 0, ["chunk_size=0"]
    for index, meta in chunks_by_index.items():
        off = int(meta["offset"])
        size = int(meta["size"])
        block_lo, block_hi = off, off + size
        if block_lo < start or block_hi > end:
            continue  # 边界不完整块
        pos = block_lo - start
        block = dl[pos : pos + size]
        checked += 1
        if len(block) != size or sha256_hex(block) != meta["sha256"]:
            failures.append(f"chunk#{index}@{off}")
    return checked, len(failures), failures


def main() -> int:
    print(f"=== 冷库取回台自测  BASE={BASE}  时间={time.strftime('%Y-%m-%d %H:%M:%S')} ===")

    # ---- 0. 健康检查 / 归档信息 / 首页 ----
    print("\n[0] 基础端点")
    status, health = json_request("GET", "/api/health")
    check("GET /api/health -> 200", status == 200 and health.get("ok") is True, f"status={status} body={health}")

    status, arch = json_request("GET", "/api/archive")
    check("GET /api/archive -> 200", status == 200, f"status={status}")
    if status != 200:
        print("归档信息不可用，终止自测")
        return 2

    K = int(arch["shard_size"])
    S = int(arch["stripe_size"])
    N = int(arch["stripe_count"])
    V = int(arch["video_size"])
    C = int(arch.get("chunk_size") or 0)
    fv_mode = arch.get("final_verify_mode") or "source_video"
    video_copy = bool(arch.get("video_copy"))
    chunk_list = arch.get("chunks") or []
    chunks_by_index = {int(c["index"]): c for c in chunk_list}
    shard_list = arch["shards"]
    shards = {s["key"]: s for s in shard_list}
    check("归档几何: 片长 64KiB / 条带=2片 / 录像=N*2*K",
          K == 65536 and S == 2 * K and V == N * 2 * K,
          f"K={K} S={S} N={N} V={V}")
    check("片清单数量 = 3*N 且每片有 sha256",
          len(shard_list) == 3 * N and all(len(s.get("sha256", "")) == 64 for s in shard_list),
          f"shards={len(shard_list)}")
    check(f"终验模式合法（实际 {fv_mode}）",
          fv_mode in ("chunk_digests", "source_video"), f"archive={ {k: arch.get(k) for k in ('format','layout','final_verify_mode','video_copy','chunk_basis_present','chunk_size','chunk_count')} }")
    if fv_mode == "chunk_digests":
        check("新归档：分块摘要依据齐备且 C 整除片长、块数=V/C",
              arch.get("chunk_basis_present") is True and C > 0 and K % C == 0
              and len(chunk_list) == int(arch.get("chunk_count") or 0) == V // C
              and all(len(c.get("sha256", "")) == 64 for c in chunk_list),
              f"C={C} chunks={len(chunk_list)} arch_chunk_count={arch.get('chunk_count')}")
        check("新归档：归档不含整份录像副本（video_file=null / video_copy=false）",
              arch.get("video_file") is None and video_copy is False,
              f"video_file={arch.get('video_file')!r} video_copy={video_copy}")
    else:
        print(f"      （服务端为旧归档 {arch.get('format')}，终验走 sample_video.bin 原片区间）")

    status, _h, index_html = http_request("GET", "/")
    check("GET / 取回页 -> 200 且含表单", status == 200 and "字节区间" in index_html.decode("utf-8", "replace"),
          f"status={status}")
    status, _h, arch_html = http_request("GET", "/archive")
    check("GET /archive 摘要页 -> 200 且含 manifest 摘要",
          status == 200 and b"SHA-256" in arch_html, f"status={status}")

    # ---- A. 跨条带读取 ----
    print("\n[A] 跨条带读取（默认预设区间，期望 6 个原片读取）")
    a_start, a_end = K, 3 * S + K  # 6 个连续数据片
    expected_refs = [
        "0:data1",
        "1:data0", "1:data1",
        "2:data0", "2:data1",
        "3:data0",
    ]
    jid_a = create_job({
        "start": a_start, "end": a_end,
        "time_limit": 10, "max_reads": 12,
    })
    job_a = wait_job(jid_a, timeout_s=25)
    check("A1 任务 ready", job_a["status"] == "ready",
          f"status={job_a['status']} reason={job_a.get('reason')} msg={job_a.get('message')}")
    check("A2 实发读片数 == 6", job_a["reads_issued"] == 6,
          f"reads_issued={job_a['reads_issued']} records={[r['ref'] for r in job_a['records']]}")
    check("A3 读取片序列与计划一致",
          [r["ref"] for r in job_a["records"]] == expected_refs,
          f"actual={[r['ref'] for r in job_a['records']]}")
    check("A4 全部原片摘要通过、无重建",
          job_a["reads_ok"] == 6 and job_a["reconstruction_count"] == 0
          and all(r["status"] == "ok" and r["digest_ok"] for r in job_a["records"]),
          json.dumps(job_a["records"], ensure_ascii=False)[:600])
    res_a = job_a.get("result") or {}
    check("A5 结果长度 == 区间长度", res_a.get("length") == a_end - a_start == 6 * K,
          f"result={res_a}")
    check("A6 组装摘要 == 引擎计算的原片区间摘要",
          res_a.get("sha256") == res_a.get("source_slice_sha256") and res_a.get("match_source") is True,
          f"result={res_a}")
    dl_status, dl_bytes, dl_headers = download(jid_a)
    check("A7 下载 -> 200 且字节 SHA-256 与任务结果一致",
          dl_status == 200 and sha256_hex(dl_bytes) == res_a.get("sha256")
          and len(dl_bytes) == a_end - a_start,
          f"status={dl_status} len={len(dl_bytes)} sha={sha256_hex(dl_bytes)[:16]}")
    check("A8 下载头带文件名与结果摘要",
          "attachment" in dl_headers.get("Content-Disposition", "")
          and dl_headers.get("X-Result-Sha256") == res_a.get("sha256"),
          str({k: v for k, v in dl_headers.items() if k.lower().startswith(('content-disposition', 'x-result'))}))
    print(f"      用时 {job_a['elapsed_ms']} ms，下载 {len(dl_bytes)} B")

    # A9. 终验记录：模式与归档一致，且确实核对了位置块/段。
    fv_a = job_a.get("final_verify") or {}
    if fv_mode == "chunk_digests":
        expect_blocks_a = (a_end - 1) // C - a_start // C + 1
        check("A9 终验为 chunk_digests 且块数=区间覆盖分块数、终验处理字节>0",
              fv_a.get("ok") is True and fv_a.get("mode") == "chunk_digests"
              and fv_a.get("blocks_checked") == expect_blocks_a
              and fv_a.get("bytes_hashed", 0) >= expect_blocks_a * C - C,
              f"fv={json.dumps(fv_a, ensure_ascii=False)[:400]} expect_blocks={expect_blocks_a}")
        # A10. 只用校验资料独立复核下载字节（A 区间与分块对齐，所有块都是完整块）。
        checked_a, bad_a, detail_a = verify_download_against_chunks(
            dl_bytes, a_start, a_end, chunks_by_index, C)
        check("A10 下载字节可被 chunks.json 位置分块摘要逐块独立复核（无原录像）",
              bad_a == 0 and checked_a == (a_end - a_start) // C,
              f"checked={checked_a} bad={bad_a} detail={detail_a[:5]}")
    else:
        check("A9 旧归档终验为 source_video 且通过（1 个区间段）",
              fv_a.get("ok") is True and fv_a.get("mode") == "source_video"
              and fv_a.get("blocks_checked") == 1
              and fv_a.get("bytes_hashed") == a_end - a_start,
              f"fv={json.dumps(fv_a, ensure_ascii=False)[:400]}")

    # ---- B. 坏片重建 ----
    print("\n[B] 坏片 XOR 重建（条带5 data0 损坏，期望 3 读 + 1 重建）")
    b_stripe = 5
    b_start, b_end = b_stripe * S, b_stripe * S + K
    corrupt_ref = f"{b_stripe}:data0"
    jid_b = create_job({
        "start": b_start, "end": b_end,
        "time_limit": 10, "max_reads": 4,
        "corrupt_ref": corrupt_ref,
    })
    job_b = wait_job(jid_b, timeout_s=25)
    check("B1 任务 ready（额度内重建成功）", job_b["status"] == "ready",
          f"status={job_b['status']} reason={job_b.get('reason')} msg={job_b.get('message')}")
    check("B2 实发读片数 == 3（坏原片 + data1 + parity）", job_b["reads_issued"] == 3,
          f"reads={job_b['reads_issued']} refs={[r['ref'] for r in job_b['records']]}")
    recs_b = job_b["records"]
    check("B3 首片为损坏目标且摘要不符",
          recs_b[0]["ref"] == corrupt_ref and recs_b[0]["status"] == "digest_mismatch"
          and recs_b[0]["digest_ok"] is False,
          json.dumps(recs_b[0], ensure_ascii=False)[:400])
    check("B4 修复读为 5:data1 与 5:parity 且摘要通过",
          [r["ref"] for r in recs_b[1:]] == [f"{b_stripe}:data1", f"{b_stripe}:parity"]
          and all(r["status"] == "ok" and r["digest_ok"] for r in recs_b[1:]),
          json.dumps(recs_b[1:], ensure_ascii=False)[:400])
    check("B5 存在 1 条重建记录且重建摘要通过",
          job_b["reconstruction_count"] == 1
          and job_b["rebuilds"][0]["ref"] == corrupt_ref
          and job_b["rebuilds"][0]["digest_ok"] is True
          and job_b["rebuilds"][0]["sha256"] == job_b["rebuilds"][0]["expected_sha256"],
          json.dumps(job_b["rebuilds"], ensure_ascii=False)[:500])
    res_b = job_b.get("result") or {}
    check("B6 重建后组装结果与原片区间一致",
          res_b.get("match_source") is True and res_b.get("length") == K, f"result={res_b}")
    dl_status_b, dl_bytes_b, _ = download(jid_b)
    b_download_sha = sha256_hex(dl_bytes_b)
    b_manifest_sha = shards[corrupt_ref]["sha256"]
    check("B7 下载 200；下载字节 = 任务结果 = 清单中被损坏原片的摘要（重建还原）",
          dl_status_b == 200 and b_download_sha == res_b.get("sha256") == b_manifest_sha,
          f"dl={dl_status_b} sha={b_download_sha[:16]} "
          f"result={str(res_b.get('sha256'))[:16]} manifest={b_manifest_sha[:16]}")
    print(f"      用时 {job_b['elapsed_ms']} ms")

    # ---- C. 限额失败 ----
    print("\n[C] 读片次数上限失败（同坏片，max_reads=2）")
    jid_c = create_job({
        "start": b_start, "end": b_end,
        "time_limit": 10, "max_reads": 2,
        "corrupt_ref": corrupt_ref,
    })
    job_c = wait_job(jid_c, timeout_s=25)
    check("C1 任务 failed 且原因 quota",
          job_c["status"] == "failed" and job_c["reason"] == "quota",
          f"status={job_c['status']} reason={job_c.get('reason')} msg={job_c.get('message')}")
    check("C2 实发读片数 == 2（坏原片 + 1 片修复读）", job_c["reads_issued"] == 2,
          f"reads={job_c['reads_issued']} refs={[r['ref'] for r in job_c['records']]}")
    check("C3 无重建成功记录", job_c["reconstruction_count"] == 0,
          f"rebuilds={job_c['rebuilds']}")
    check("C4 失败信息提及上限", "上限" in (job_c.get("message") or ""), f"msg={job_c.get('message')}")
    dl_status_c, dl_bytes_c, _ = download(jid_c)
    check("C5 下载闸门拒绝 -> HTTP 409", dl_status_c == 409,
          f"status={dl_status_c} body={dl_bytes_c[:200]!r}")
    status, err_c = json_request("GET", f"/api/jobs/{jid_c}")
    check("C6 事后查询仍为 failed（不可翻案）",
          status == 200 and err_c.get("status") == "failed" and err_c.get("reason") == "quota",
          f"status={status} job={err_c}")

    # ---- D. 时限 + 迟到片 ----
    print("\n[D] 取回时限与迟到片（条带7 data0 延迟 2000ms，时限 1s）")
    d_stripe = 7
    d_ref = f"{d_stripe}:data0"
    d_start, d_end = d_stripe * S, d_stripe * S + K
    t_d0 = time.monotonic()
    jid_d = create_job({
        "start": d_start, "end": d_end,
        "time_limit": 1, "max_reads": 4,
        "delay_ref": d_ref, "delay_ms": 2000,
    })
    job_d = wait_job(jid_d, timeout_s=10)
    wall_fail = time.monotonic() - t_d0
    check("D1 任务 failed 且原因 timeout",
          job_d["status"] == "failed" and job_d["reason"] == "timeout",
          f"status={job_d['status']} reason={job_d.get('reason')} msg={job_d.get('message')}")
    check("D2 失败在时限附近（< 2.5s，没有等满 2s 延迟）", wall_fail < 2.5,
          f"wall_to_terminal={wall_fail:.2f}s elapsed_ms={job_d['elapsed_ms']}")
    check("D3 已发出的 1 次读取计入次数", job_d["reads_issued"] == 1,
          f"reads={job_d['reads_issued']}")
    dl_status_d1, _b, _h = download(jid_d)
    check("D4 失败当下下载 -> 409", dl_status_d1 == 409, f"status={dl_status_d1}")

    # 等待后台迟到读（约 2s）回填，然后验证终态不被改变
    late_seen = False
    job_d_late = job_d
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        status, job_d_late = json_request("GET", f"/api/jobs/{jid_d}")
        recs = job_d_late.get("records", [])
        if any(r.get("late_ignored") for r in recs):
            late_seen = True
            break
        time.sleep(0.25)
    check("D5 迟到读完成并被标记 late_ignored", late_seen,
          f"records={json.dumps(job_d_late.get('records'), ensure_ascii=False)[:600]}")
    check("D6 迟到后任务仍是 failed/timeout",
          job_d_late["status"] == "failed" and job_d_late["reason"] == "timeout",
          f"status={job_d_late['status']} reason={job_d_late['reason']}")
    check("D7 迟到没有增加读片计数（仍为 1）", job_d_late["reads_issued"] == 1,
          f"reads={job_d_late['reads_issued']}")
    dl_status_d2, dl_bytes_d2, _ = download(jid_d)
    check("D8 迟到片到达后下载仍为 409（不能翻案）", dl_status_d2 == 409,
          f"status={dl_status_d2} body={dl_bytes_d2[:200]!r}")

    # ---- E. 参数校验 ----
    print("\n[E] 参数校验")
    status, bad = json_request("POST", "/api/jobs", {"start": 100, "end": 50, "time_limit": 1})
    check("E1 start>=end -> 400", status == 400 and "区间" in json.dumps(bad, ensure_ascii=False),
          f"status={status} body={bad}")
    status, bad = json_request("POST", "/api/jobs", {"start": 0, "end": V + 1, "time_limit": 1})
    check("E2 超出录像大小 -> 400", status == 400, f"status={status} body={bad}")
    status, bad = json_request("POST", "/api/jobs", {"start": 0, "end": 10, "time_limit": 1, "max_reads": 0})
    check("E3 max_reads=0 -> 400", status == 400, f"status={status} body={bad}")
    status, bad = json_request("POST", "/api/jobs", {"start": 0, "end": 10, "time_limit": 1, "corrupt_ref": "99:data0"})
    check("E4 非法片标识 -> 400", status == 400, f"status={status} body={bad}")
    status, _h, _b = http_request("GET", "/api/jobs/does-not-exist")
    check("E5 未知任务 -> 404", status == 404, f"status={status}")

    # ---- F. 错拼拦截（各片都验过，终验按位置拦住错序/错位） ----
    print("\n[F] 错拼拦截：跨条带 6 片全部摘要通过，注入 swap 拼接错序")
    jid_f = create_job({
        "start": a_start, "end": a_end,
        "time_limit": 10, "max_reads": 12, "stitch_fault": "swap",
    })
    job_f = wait_job(jid_f, timeout_s=25)
    fv_f = job_f.get("final_verify") or {}
    check("F1 错拼任务 failed", job_f["status"] == "failed",
          f"status={job_f['status']} reason={job_f.get('reason')} msg={job_f.get('message')}")
    check("F2 失败原因为终验位置核对不符 final_verify_failed",
          job_f.get("reason") == "final_verify_failed" and fv_f.get("ok") is False
          and fv_f.get("reason") == "final_verify_failed",
          f"job_reason={job_f.get('reason')} fv={json.dumps(fv_f, ensure_ascii=False)[:400]}")
    check("F3 六片读取本身全部摘要通过（证明片验过仍被终验拦截）",
          job_f["reads_issued"] == 6 and job_f["reconstruction_count"] == 0
          and all(r["status"] == "ok" and r["digest_ok"] for r in job_f["records"]),
          json.dumps([(r["ref"], r["status"], r["digest_ok"]) for r in job_f["records"]], ensure_ascii=False))
    check("F4 终验记录指出位置/拼接不一致",
          bool(fv_f.get("message")) and ("位置" in fv_f["message"] or "拼接" in fv_f["message"] or "错序" in fv_f["message"]),
          f"fv.message={fv_f.get('message')}")
    dl_status_f, dl_bytes_f, _ = download(jid_f)
    check("F5 错拼任务下载闸门关闭 -> HTTP 409", dl_status_f == 409,
          f"status={dl_status_f} body={dl_bytes_f[:200]!r}")

    print("\n[F2] 错位拦截：首段落点平移 16 字节（shift）")
    jid_f2 = create_job({
        "start": a_start, "end": a_end,
        "time_limit": 10, "max_reads": 12, "stitch_fault": "shift",
    })
    job_f2 = wait_job(jid_f2, timeout_s=25)
    check("F6 shift 错位同样 failed/final_verify_failed 且下载 409",
          job_f2["status"] == "failed" and job_f2.get("reason") == "final_verify_failed"
          and (job_f2.get("final_verify") or {}).get("ok") is False
          and download(jid_f2)[0] == 409,
          f"status={job_f2['status']} reason={job_f2.get('reason')} msg={job_f2.get('message')}")

    # ---- G. 片内截取（起止点落片内/分块内部）+ 无整份副本新归档 ----
    print("\n[G] 片内截取：start/end 均落在片内，跨 4 条带 6 个数据片")
    g_start = K + 1234          # 条带0 data1（起点 K）片内 +1234，且在 4KiB 块内部
    g_end = 3 * S + K - 777     # 条带3 data0（终点 3S+K）回退 777，落在末块内部
    g0_ok = 0 < 1234 < K and 0 < 777 < K
    g0_detail = f"K={K}"
    if C > 0:
        # 新归档：两个端点都不应落在分块边界上（确为“块内”起止）。
        g0_ok = g0_ok and (g_start % C != 0) and (g_end % C != 0)
        g0_detail = f"K={K} C={C} g_start%C={g_start % C} g_end%C={g_end % C}"
    check("G0 片内偏移假设成立（偏移小于片长；新归档下端点非分块对齐）", g0_ok, g0_detail)
    jid_g = create_job({
        "start": g_start, "end": g_end,
        "time_limit": 10, "max_reads": 12,
    })
    job_g = wait_job(jid_g, timeout_s=25)
    fv_g = job_g.get("final_verify") or {}
    check("G1 片内截取任务 ready", job_g["status"] == "ready",
          f"status={job_g['status']} reason={job_g.get('reason')} msg={job_g.get('message')}")
    check("G2 实发 6 片且序列与跨条带计划一致（首尾为片内子段）",
          job_g["reads_issued"] == 6
          and [r["ref"] for r in job_g["records"]] == expected_refs
          and job_g["reconstruction_count"] == 0,
          f"reads={job_g['reads_issued']} refs={[r['ref'] for r in job_g['records']]}")
    res_g = job_g.get("result") or {}
    g_len = g_end - g_start
    check("G3 结果长度 == 片内区间长度（6K-2011）",
          res_g.get("length") == g_len == 6 * K - 2011,
          f"result={res_g.get('length')} expect={g_len}")
    check("G4 终验通过且模式与归档一致",
          fv_g.get("ok") is True and fv_g.get("mode") == fv_mode
          and res_g.get("match_source") is True,
          f"fv={json.dumps(fv_g, ensure_ascii=False)[:400]}")
    dl_status_g, dl_bytes_g, dl_h_g = download(jid_g)
    check("G5 下载 200、长度正确、SHA-256 与任务结果一致",
          dl_status_g == 200 and len(dl_bytes_g) == g_len
          and sha256_hex(dl_bytes_g) == res_g.get("sha256")
          and dl_h_g.get("X-Result-Sha256") == res_g.get("sha256"),
          f"status={dl_status_g} len={len(dl_bytes_g)} sha={sha256_hex(dl_bytes_g)[:16]}")
    if fv_mode == "chunk_digests" and C > 0:
        checked_g, bad_g, detail_g = verify_download_against_chunks(
            dl_bytes_g, g_start, g_end, chunks_by_index, C)
        check("G6 下载中所有完整位置块均与 chunks.json 摘要独立一致",
              bad_g == 0 and checked_g > 50,
              f"checked_full_chunks={checked_g} bad={bad_g} detail={detail_g[:5]}")
        expect_blocks_g = (g_end - 1) // C - g_start // C + 1
        check("G7 服务端终验覆盖的块数与区间相交分块数一致（含两个边界块）",
              fv_g.get("blocks_checked") == expect_blocks_g,
              f"blocks={fv_g.get('blocks_checked')} expect={expect_blocks_g}")
        check("G8 演示前提：运行中的归档确为无整份副本的 v2（API 元数据）",
              arch.get("format", "").startswith("cold-video-stripes-v2")
              and arch.get("video_file") is None and arch.get("video_copy") is False,
              f"format={arch.get('format')} video_file={arch.get('video_file')!r}")
    else:
        print("      （旧归档模式：G6–G8 的分块独立复核/无副本断言跳过；片内截取与原片终验已由 G1–G5 覆盖）")
    print(f"      G 区间 [{g_start},{g_end}) = {g_len} B，用时 {job_g['elapsed_ms']} ms，"
          f"终验 {fv_g.get('blocks_checked')} 块 / {fv_g.get('bytes_hashed')} B")

    # ---- 汇总 ----
    print(f"\n=== 结果：{PASS} 通过 / {FAIL} 失败 ===")
    if FAIL:
        print("失败项：")
        for item in FAILURES:
            print("  - " + item)
        return 1
    print("全部自测通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
