"""第二轮新归档（v2 · shardonly + 位置分块终验）专项测试。

覆盖任务要求的三个自测场景在引擎层的精确断言，以及“校验依据缺失/不符
fail-closed”和 Flask 下载闸门：

* 跨片截取且起止点落在片内/分块内部：下载字节必须等于确定性录像生成器
  对应区间（独立预言机），终验为 chunk_digests 且块数正确；
* 坏片重建在无整份副本归档上仍按原读片计数 + XOR 规则成功；
* 错拼（swap/shift 注入）即使各片摘要全过，也被位置终验拦截、不可下载；
* chunks.json 缺失或摘要被篡改 -> 任务失败（verify_basis_missing /
  final_verify_failed），下载闸门 409；
* Flask test client 端到端：无副本归档上发起 -> ready -> 下载字节正确；
  错拼任务 -> failed -> 下载 409。

运行：python3 -m unittest tests.test_shardonly -v
"""
from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path

from app.archive_builder import build_archive, _generate_video
from app.engine import JobStore, RetrievalParams, run_job
from app.storage import Archive, sha256_bytes

SHARD = 1024
STRIPES = 4
CHUNK = 256
S = 2 * SHARD
V = STRIPES * S


class ShardOnlyBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "archive"
        self.manifest = build_archive(
            self.root, shard_size=SHARD, stripe_count=STRIPES, chunk_size=CHUNK,
            layout="shardonly",
        )
        self.archive = Archive(self.root)
        self.store = JobStore()
        # 与 builder 同一确定性生成器（独立于归档目录，充当原录像字节预言机）。
        self.video_oracle = _generate_video(V, SHARD, STRIPES)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def execute(self, **kw) -> object:
        defaults = dict(
            start=0, end=SHARD, time_limit=5.0, max_reads=12,
            delay_ref=None, delay_ms=0, corrupt_ref=None, stitch_fault=None,
        )
        defaults.update(kw)
        params = RetrievalParams(**defaults)
        job = self.store.create(params)
        run_job(job, self.archive)
        return job

    def wait_web(self, client, job_id: str, timeout: float = 8.0) -> dict:
        deadline = time.monotonic() + timeout
        last: dict = {}
        while time.monotonic() < deadline:
            resp = client.get(f"/api/jobs/{job_id}")
            self.assertEqual(200, resp.status_code)
            last = resp.get_json()
            if last["status"] in ("ready", "failed"):
                return last
            time.sleep(0.02)
        raise AssertionError(f"job {job_id} did not terminal: {last}")


class TestShardOnlyLayout(ShardOnlyBase):
    def test_archive_has_shards_and_chunk_basis_but_no_video_copy(self) -> None:
        self.assertFalse((self.root / "sample_video.bin").exists())
        self.assertIsNone(self.archive.video_path)
        self.assertFalse(self.archive.has_video_copy)
        self.assertEqual("shardonly", self.archive.layout)
        self.assertEqual("chunk_digests", self.archive.final_verify_mode)
        self.assertTrue((self.root / "chunks.json").is_file())
        self.assertIsNotNone(self.archive.chunk_basis)
        self.assertEqual(V // CHUNK, self.archive.chunk_basis["chunk_count"])
        self.assertEqual(3 * STRIPES, len(self.archive.shards))
        # 每片侧车摘要存在
        self.assertTrue((self.root / "shards" / "stripe_0000_data0.bin.sha256").is_file())
        # manifest 仍保留整段录像摘要（只是摘要值，不是副本）
        self.assertEqual(sha256_bytes(self.video_oracle), self.manifest["video_sha256"])


class TestCrossShardIntraShard(ShardOnlyBase):
    def test_intra_shard_endpoints_match_video_oracle(self) -> None:
        # start 在 0:data1 片内 +37（且在第 4 个 256B 块内部）；
        # end 在 3:data0 片末回退 91（落在最后一块内部）。
        start = SHARD + 37
        end = 3 * S + SHARD - 91
        job = self.execute(start=start, end=end)
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(6, d["reads_issued"])
        self.assertEqual(
            ["0:data1", "1:data0", "1:data1", "2:data0", "2:data1", "3:data0"],
            [r["ref"] for r in d["records"]],
        )
        self.assertEqual(0, d["reconstruction_count"])
        # 下载候选字节必须与确定性原录像对应区间逐字节一致。
        self.assertEqual(self.video_oracle[start:end], job.result_bytes)
        fv = d["final_verify"]
        self.assertIsNotNone(fv)
        self.assertTrue(fv["ok"], msg=fv)
        self.assertEqual("chunk_digests", fv["mode"])
        expect_blocks = (end - 1) // CHUNK - start // CHUNK + 1
        self.assertEqual(expect_blocks, fv["blocks_checked"])
        self.assertEqual(expect_blocks * CHUNK, fv["bytes_hashed"])
        self.assertTrue(d["result"]["match_source"])
        self.assertEqual("chunk_digests", d["result"]["verify_mode"])

    def test_shard_aligned_cross_stripes(self) -> None:
        start, end = SHARD, 3 * S + SHARD
        job = self.execute(start=start, end=end)
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(6, d["reads_issued"])
        self.assertEqual(self.video_oracle[start:end], job.result_bytes)
        self.assertTrue(d["final_verify"]["ok"])

    def test_short_interval_inside_one_chunk_touches_only_one_block(self) -> None:
        # 区间完全落在 0:data1 片内、且落在同一个 256B 位置块内部：
        # 只需读 1 片，终验只哈希 1 个分块（256 B），而不是整片 1024 B。
        start, end = SHARD + 37, SHARD + 100  # [1061,1124) ⊂ 块4 [1024,1280)
        job = self.execute(start=start, end=end)
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(1, d["reads_issued"])
        self.assertEqual(["0:data1"], [r["ref"] for r in d["records"]])
        fv = d["final_verify"]
        self.assertTrue(fv["ok"], msg=fv)
        self.assertEqual(1, fv["blocks_checked"])
        self.assertEqual(CHUNK, fv["bytes_hashed"])
        self.assertEqual(self.video_oracle[start:end], job.result_bytes)

    def test_params_accept_and_reject_stitch_fault(self) -> None:
        params = RetrievalParams.from_mapping(
            {"start": "0", "end": str(SHARD), "stitch_fault": "swap"}, self.archive)
        self.assertEqual("swap", params.stitch_fault)
        params2 = RetrievalParams.from_mapping(
            {"start": "0", "end": str(SHARD), "stitch_fault": ""}, self.archive)
        self.assertIsNone(params2.stitch_fault)
        with self.assertRaises(ValueError):
            RetrievalParams.from_mapping(
                {"start": "0", "end": str(SHARD), "stitch_fault": "bogus"}, self.archive)


class TestWrongStitchInterception(ShardOnlyBase):
    def test_swap_order_intercepted_even_though_all_shards_verified(self) -> None:
        start, end = SHARD, 3 * S + SHARD
        job = self.execute(start=start, end=end, stitch_fault="swap")
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("final_verify_failed", d["reason"])
        # 六片读取全部成功且片摘要通过：错拼发生在组装层。
        self.assertEqual(6, d["reads_issued"])
        self.assertTrue(all(r["status"] == "ok" and r["digest_ok"] for r in d["records"]))
        self.assertEqual(0, d["reconstruction_count"])
        self.assertIsNone(job.result_bytes)
        fv = d["final_verify"]
        self.assertFalse(fv["ok"])
        self.assertEqual("final_verify_failed", fv["reason"])
        self.assertEqual("swap", fv["stitch_fault_injected"])
        # 下载闸门语义
        self.assertIsNone(job.result)

    def test_shift_misalignment_intercepted(self) -> None:
        start = SHARD + 37
        end = 3 * S + SHARD - 91
        job = self.execute(start=start, end=end, stitch_fault="shift")
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("final_verify_failed", d["reason"])
        self.assertFalse(d["final_verify"]["ok"])
        self.assertIsNone(job.result_bytes)

    def test_direct_verifier_rejects_tampered_result(self) -> None:
        """不依赖注入开关：直接把错拼字节喂给终验，必须判不符。"""
        start, end = 0, SHARD  # 条带0 data0 整超片
        job = self.execute(start=start, end=end)
        self.assertEqual("ready", job.status)
        tampered = bytearray(job.result_bytes)
        tampered[0] ^= 0xFF
        check = self.archive.final_verify(start, end, bytes(tampered), self._verified_of(job))
        self.assertFalse(check.ok)
        self.assertEqual("final_verify_failed", check.reason)

    def _verified_of(self, job: object) -> dict[str, bytes]:
        # 重新跑一次无故障任务并从引擎内部集合不可得；改为直接用归档片构造：
        # 这里仅需覆盖区间内 data0，从磁盘读取并验摘要即可。
        from app.storage import ShardRef
        ref = ShardRef(0, "data0")
        data = self.archive.read_shard(ref)
        assert self.archive.verify_digest(ref, data)
        return {ref.key: data}


class TestBasisFailClosed(ShardOnlyBase):
    def test_missing_chunks_basis_fails_job(self) -> None:
        (self.root / "chunks.json").chmod(0o644)
        (self.root / "chunks.json").unlink()
        archive = Archive(self.root)
        self.assertIsNone(archive.chunk_basis)
        store = JobStore()
        params = RetrievalParams(start=0, end=SHARD, time_limit=5, max_reads=4,
                                delay_ref=None, delay_ms=0, corrupt_ref=None)
        job = store.create(params)
        run_job(job, archive)
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("verify_basis_missing", d["reason"])
        self.assertEqual("verify_basis_missing", d["final_verify"]["reason"])
        self.assertIsNone(job.result_bytes)

    def test_corrupt_chunks_basis_fails_job(self) -> None:
        p = self.root / "chunks.json"
        p.chmod(0o644)
        bad = json.loads(p.read_text(encoding="utf-8"))
        bad["chunks"][0]["sha256"] = "0" * 64  # 篡改第一块摘要
        p.write_text(json.dumps(bad), encoding="utf-8")
        archive = Archive(self.root)
        self.assertIsNotNone(archive.chunk_basis)  # 结构仍可解析
        store = JobStore()
        params = RetrievalParams(start=0, end=SHARD, time_limit=5, max_reads=4,
                                delay_ref=None, delay_ms=0, corrupt_ref=None)
        job = store.create(params)
        run_job(job, archive)
        d = job.to_dict()
        self.assertEqual("failed", d["status"])
        self.assertEqual("final_verify_failed", d["reason"])
        self.assertFalse(d["final_verify"]["ok"])
        self.assertEqual(0, d["final_verify"]["first_bad_block"])

    def test_malformed_chunks_basis_fails_closed(self) -> None:
        p = self.root / "chunks.json"
        p.chmod(0o644)
        p.write_text("{not json", encoding="utf-8")
        archive = Archive(self.root)
        self.assertIsNone(archive.chunk_basis)
        job = self.store.create(RetrievalParams(start=0, end=SHARD, time_limit=5, max_reads=4,
                                delay_ref=None, delay_ms=0, corrupt_ref=None))
        run_job(job, archive)
        self.assertEqual("failed", job.status)
        self.assertEqual("verify_basis_missing", job.reason)


class TestRebuildOnShardOnly(ShardOnlyBase):
    def test_corrupt_data_shard_rebuilt_with_chunk_final_verify(self) -> None:
        stripe = 2
        start, end = stripe * S, stripe * S + SHARD
        job = self.execute(start=start, end=end, max_reads=4,
                           corrupt_ref=f"{stripe}:data0")
        d = job.to_dict()
        self.assertEqual("ready", d["status"], msg=d.get("message"))
        self.assertEqual(3, d["reads_issued"])
        self.assertEqual(
            [f"{stripe}:data0", f"{stripe}:data1", f"{stripe}:parity"],
            [r["ref"] for r in d["records"]],
        )
        self.assertEqual("digest_mismatch", d["records"][0]["status"])
        self.assertEqual(1, d["reconstruction_count"])
        self.assertTrue(d["rebuilds"][0]["digest_ok"])
        # 重建 + 位置终验后的字节仍是原录像区间。
        self.assertEqual(self.video_oracle[start:end], job.result_bytes)
        self.assertEqual("chunk_digests", d["final_verify"]["mode"])
        self.assertTrue(d["final_verify"]["ok"])


class TestWebShardOnly(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "archive"
        build_archive(self.root, shard_size=SHARD, stripe_count=STRIPES,
                      chunk_size=CHUNK, layout="shardonly")
        from app.main import create_app
        self.app = create_app(archive_dir=self.root)
        self.app.testing = True
        self.client = self.app.test_client()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _wait(self, job_id: str) -> dict:
        deadline = time.monotonic() + 8
        last = {}
        while time.monotonic() < deadline:
            resp = self.client.get(f"/api/jobs/{job_id}")
            self.assertEqual(200, resp.status_code)
            last = resp.get_json()
            if last["status"] in ("ready", "failed"):
                return last
            time.sleep(0.02)
        raise AssertionError(last)

    def test_health_and_pages_reflect_shardonly(self) -> None:
        h = self.client.get("/api/health").get_json()
        self.assertTrue(h["ok"])
        self.assertEqual("chunk_digests", h["final_verify_mode"])
        self.assertFalse(h["video_copy"])
        a = self.client.get("/api/archive").get_json()
        self.assertIsNone(a["video_file"])
        self.assertEqual(V // CHUNK, a["chunk_count"])
        self.assertEqual(V // CHUNK, len(a["chunks"]))
        page = self.client.get("/")
        self.assertEqual(200, page.status_code)
        self.assertIn("仅条带片".encode(), page.data)
        arch_page = self.client.get("/archive")
        self.assertEqual(200, arch_page.status_code)
        self.assertIn("位置锚定分块摘要".encode(), arch_page.data)

    def test_http_intra_shard_job_download_and_stitch_gate(self) -> None:
        start, end = SHARD + 37, 3 * S + SHARD - 91
        resp = self.client.post("/api/jobs", json={
            "start": start, "end": end, "time_limit": 5, "max_reads": 12,
        })
        self.assertEqual(201, resp.status_code, resp.data)
        jid = resp.get_json()["job_id"]
        job = self._wait(jid)
        self.assertEqual("ready", job["status"], msg=job.get("message"))
        dl = self.client.get(f"/jobs/{jid}/download")
        self.assertEqual(200, dl.status_code)
        self.assertEqual(end - start, len(dl.data))
        oracle = _generate_video(V, SHARD, STRIPES)[start:end]
        self.assertEqual(oracle, dl.data)
        self.assertEqual(sha256_bytes(dl.data), dl.headers["X-Result-Sha256"])

        # 错拼任务：终验拦截，下载 409。
        resp2 = self.client.post("/api/jobs", json={
            "start": SHARD, "end": 3 * S + SHARD, "time_limit": 5,
            "max_reads": 12, "stitch_fault": "swap",
        })
        jid2 = resp2.get_json()["job_id"]
        job2 = self._wait(jid2)
        self.assertEqual("failed", job2["status"])
        self.assertEqual("final_verify_failed", job2["reason"])
        dl2 = self.client.get(f"/jobs/{jid2}/download")
        self.assertEqual(409, dl2.status_code)

    def test_form_submit_redirects_to_job_page(self) -> None:
        resp = self.client.post("/submit", data={
            "start": str(SHARD), "end": str(3 * S + SHARD),
            "time_limit": "5", "max_reads": "12",
            "stitch_fault": "swap",
        })
        self.assertEqual(303, resp.status_code)
        page = self.client.get(resp.headers["Location"])
        self.assertEqual(200, page.status_code)
        # 服务端首屏快照立即回显拼接故障参数（任务随后由后台线程终态化）。
        self.assertIn("拼接故障注入".encode(), page.data)
        self.assertIn(b"swap", page.data)


if __name__ == "__main__":
    unittest.main(verbosity=2)
