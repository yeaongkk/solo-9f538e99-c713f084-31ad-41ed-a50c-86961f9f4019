"""冷库归档的只读访问层：片定位、读取（含故障注入）、摘要校验与终验。

支持两代归档：

* v2 ``cold-video-stripes-v2-shardonly``：归档内**没有整份录像**，终验只用
  本次取回并验过摘要的片（含 XOR 重建片）+ ``chunks.json`` 中按原录像位置
  锚定的分块摘要，逐块核对后再比对待下载字节的位置拼接结果；
* v1 ``cold-video-stripes-v1``（旧归档）：保留 ``sample_video.bin``，终验
  直接比对原录像对应区间。

两种路径下，片级 SHA-256 校验、读片计数与 XOR 重建规则完全一致。
"""
from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

ROLES = ("data0", "data1", "parity")
ROLE_CN = {
    "data0": "数据片0",
    "data1": "数据片1",
    "parity": "XOR校验片",
}

REASON_BASIS_MISSING = "verify_basis_missing"
REASON_FINAL_MISMATCH = "final_verify_failed"


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True, order=True)
class ShardRef:
    """定位一个条带内的某一片。"""

    stripe: int
    role: str

    def __post_init__(self) -> None:
        if self.role not in ROLES:
            raise ValueError(f"未知片角色: {self.role!r}（应为 {ROLES}）")
        if self.stripe < 0:
            raise ValueError("条带号不能为负")

    @property
    def key(self) -> str:
        return f"{self.stripe}:{self.role}"

    @property
    def label(self) -> str:
        return f"条带{self.stripe:02d}/{ROLE_CN[self.role]}"

    @classmethod
    def parse(cls, text: str) -> "ShardRef":
        try:
            stripe_text, role = str(text).strip().split(":", 1)
            return cls(int(stripe_text), role.strip())
        except (ValueError, AttributeError) as exc:
            raise ValueError(f"非法片标识 {text!r}，应为 '条带号:角色'，如 '3:data0'") from exc


@dataclass
class FinalCheck:
    """一次终验的结果（可直接 JSON 序列化进任务快照）。"""

    ok: bool
    mode: str  # chunk_digests | source_video
    reason: Optional[str] = None
    message: str = ""
    basis: str = ""
    blocks_checked: int = 0
    bytes_hashed: int = 0
    actual_sha256: Optional[str] = None
    reference_sha256: Optional[str] = None
    first_bad_block: Optional[int] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "mode": self.mode,
            "reason": self.reason,
            "message": self.message,
            "basis": self.basis,
            "blocks_checked": self.blocks_checked,
            "bytes_hashed": self.bytes_hashed,
            "actual_sha256": self.actual_sha256,
            "reference_sha256": self.reference_sha256,
            "first_bad_block": self.first_bad_block,
        }


class Archive:
    """对落盘归档的只读封装。"""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        manifest_path = self.root / "manifest.json"
        if not manifest_path.is_file():
            raise FileNotFoundError(f"归档清单不存在: {manifest_path}（请先运行 archive_builder）")
        self.manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.shard_size = int(self.manifest["shard_size"])
        self.stripe_size = int(self.manifest["stripe_size"])
        self.stripe_count = int(self.manifest["stripe_count"])
        self.video_size = int(self.manifest["video_size"])
        self.shards: dict[str, dict[str, Any]] = self.manifest["shards"]

        self.format = str(self.manifest.get("format", "cold-video-stripes-v1"))
        self.layout = str(
            self.manifest.get("layout")
            or ("legacy" if self.format == "cold-video-stripes-v1" else "shardonly")
        )
        self.final_verify_mode: str = str(
            self.manifest.get("final_verify_mode")
            or ("source_video" if self.layout == "legacy" else "chunk_digests")
        )

        video_name = self.manifest.get("video_file")
        self.video_path: Optional[Path] = self.root / str(video_name) if video_name else None
        self.has_video_copy: bool = bool(self.video_path is not None and self.video_path.is_file())

        # 位置锚定分块摘要（v2 终验依据；旧归档若有 chunks.json 也可使用）。
        self.chunk_size = int(self.manifest.get("chunk_size", 0) or 0)
        self.chunk_basis: Optional[dict[str, Any]] = None
        self.chunk_basis_error: Optional[str] = None
        chunk_file = self.manifest.get("chunk_digest_file")
        if not chunk_file and (self.root / "chunks.json").is_file():
            chunk_file = "chunks.json"
        if chunk_file:
            self._load_chunk_basis(str(chunk_file))

    def _load_chunk_basis(self, chunk_file: str) -> None:
        path = self.root / chunk_file
        try:
            basis = json.loads(path.read_text(encoding="utf-8"))
            entries = basis.get("chunks")
            if not isinstance(entries, list) or not entries:
                raise ValueError("chunks 列表为空或格式错误")
            chunk_size = int(basis.get("chunk_size") or self.chunk_size)
            if chunk_size <= 0:
                raise ValueError("chunk_size 非法")
            by_index: dict[int, dict[str, Any]] = {}
            for entry in entries:
                index = int(entry["index"])
                offset = int(entry["offset"])
                size = int(entry["size"])
                digest = str(entry["sha256"])
                if len(digest) != 64:
                    raise ValueError(f"块 {index} 摘要不是 64 位 hex")
                if index in by_index:
                    raise ValueError(f"块索引重复: {index}")
                by_index[index] = {"index": index, "offset": offset, "size": size, "sha256": digest}
            self.chunk_size = chunk_size
            self.chunk_basis = {
                "file": chunk_file,
                "chunk_size": chunk_size,
                "chunk_count": len(entries),
                "chunks": entries,
                "by_index": by_index,
            }
        except (OSError, ValueError, KeyError, json.JSONDecodeError) as exc:
            # 依据缺失/损坏：不阻止应用启动，但任何终验都必须 fail-closed。
            self.chunk_basis = None
            self.chunk_basis_error = f"{type(exc).__name__}: {exc}"

    # ---- 定位与摘要 ----
    def meta(self, ref: ShardRef) -> dict[str, Any]:
        try:
            return self.shards[ref.key]
        except KeyError as exc:
            raise KeyError(f"清单中没有片 {ref.key}") from exc

    def expected_digest(self, ref: ShardRef) -> str:
        return str(self.meta(ref)["sha256"])

    def shard_path(self, ref: ShardRef) -> Path:
        return self.root / str(self.meta(ref)["file"])

    def all_refs(self) -> list[ShardRef]:
        return [ShardRef(i, role) for i in range(self.stripe_count) for role in ROLES]

    def verify_digest(self, ref: ShardRef, data: bytes) -> bool:
        return sha256_bytes(data) == self.expected_digest(ref)

    def chunk_entries(self) -> list[dict[str, Any]]:
        """供 API/自测使用的分块摘要条目（不含内部索引表）。"""
        if not self.chunk_basis:
            return []
        return [dict(e) for e in self.chunk_basis["chunks"]]

    # ---- 读取 ----
    def read_shard(
        self,
        ref: ShardRef,
        *,
        delay_seconds: float = 0.0,
        corrupt: bool = False,
    ) -> bytes:
        """读取一片。

        ``delay_seconds`` 在真正读盘前睡眠，模拟冷库存取延迟；
        ``corrupt=True`` 时在读出的字节中部翻转一个比特，模拟坏片
        （只影响本次读返回值，不落盘、不改归档）。
        """
        if delay_seconds and delay_seconds > 0:
            time.sleep(delay_seconds)
        data = self.shard_path(ref).read_bytes()
        if corrupt:
            buf = bytearray(data)
            pos = len(buf) // 2
            buf[pos] ^= 0xA5
            data = bytes(buf)
        return data

    def read_source_slice(self, start: int, end: int) -> bytes:
        """直接读取旧归档只读原片的指定区间（旧布局终验用，不计读片次数）。"""
        if self.video_path is None:
            raise FileNotFoundError("当前归档未保存整份录像副本（shardonly 布局）")
        with self.video_path.open("rb") as fh:
            fh.seek(start)
            return fh.read(end - start)

    def source_slice_digest(self, start: int, end: int) -> str:
        return sha256_bytes(self.read_source_slice(start, end))

    # ---- 终验 ----
    def final_verify(
        self,
        start: int,
        end: int,
        result_bytes: bytes,
        verified: dict[str, bytes],
    ) -> FinalCheck:
        """按原录像位置核对待下载字节。

        * ``source_video``（旧归档）：与 ``sample_video.bin`` 对应区间逐字节比对；
        * ``chunk_digests``（新归档）：仅使用本次取回已验过的片（``verified``，
          含 XOR 重建片）与 ``chunks.json`` 位置分块摘要——逐块验摘要，再把
          待下载字节与按位置重建的规范区间拼接结果比对，拦住错序/错位。
        """
        if self.final_verify_mode == "source_video":
            return self._final_verify_source_video(start, end, result_bytes)
        return self._final_verify_chunks(start, end, result_bytes, verified)

    def _final_verify_source_video(
        self, start: int, end: int, result_bytes: bytes
    ) -> FinalCheck:
        basis = self.video_path.name if self.video_path is not None else "sample_video.bin"
        if self.video_path is None or not self.video_path.is_file():
            return FinalCheck(
                ok=False,
                mode="source_video",
                reason=REASON_BASIS_MISSING,
                message="旧归档终验依据缺失：未找到原录像 sample_video.bin，无法按原录像区间核对，任务失败且不可下载",
                basis=basis,
            )
        try:
            expected = self.read_source_slice(start, end)
        except OSError as exc:
            return FinalCheck(
                ok=False,
                mode="source_video",
                reason=REASON_BASIS_MISSING,
                message=f"读取原录像区间失败，终验依据缺失：{type(exc).__name__}: {exc}",
                basis=basis,
            )
        actual_sha = sha256_bytes(result_bytes)
        reference_sha = sha256_bytes(expected)
        if result_bytes != expected:
            return FinalCheck(
                ok=False,
                mode="source_video",
                reason=REASON_FINAL_MISMATCH,
                message=(
                    f"组装字节与原录像区间 [{start},{end}) 不一致（实际 {len(result_bytes)} B / "
                    f"原片 {len(expected)} B），可能存在拼接错序或错位，终验拦截"
                ),
                basis=basis,
                blocks_checked=1,
                bytes_hashed=len(expected),
                actual_sha256=actual_sha,
                reference_sha256=reference_sha,
            )
        return FinalCheck(
            ok=True,
            mode="source_video",
            message=f"旧归档终验通过：下载字节与原录像 [{start},{end}) 区间逐字节一致",
            basis=basis,
            blocks_checked=1,
            bytes_hashed=len(expected),
            actual_sha256=actual_sha,
            reference_sha256=reference_sha,
        )

    def _final_verify_chunks(
        self,
        start: int,
        end: int,
        result_bytes: bytes,
        verified: dict[str, bytes],
    ) -> FinalCheck:
        basis_file = str(self.chunk_basis["file"]) if self.chunk_basis else "chunks.json"
        if self.chunk_basis is None:
            return FinalCheck(
                ok=False,
                mode="chunk_digests",
                reason=REASON_BASIS_MISSING,
                message=(
                    "新归档终验依据缺失：位置分块摘要 chunks.json 不存在或无法解析"
                    f"（{self.chunk_basis_error or '文件缺失'}）；按规则任务失败且不可下载"
                ),
                basis=basis_file,
            )

        chunk_size = int(self.chunk_basis["chunk_size"])
        by_index = self.chunk_basis["by_index"]  # type: ignore[assignment]
        if len(result_bytes) != end - start:
            return FinalCheck(
                ok=False,
                mode="chunk_digests",
                reason=REASON_FINAL_MISMATCH,
                message=f"组装长度 {len(result_bytes)} 与请求区间长度 {end - start} 不符，终验拦截",
                basis=basis_file,
            )

        first_index = start // chunk_size
        last_index = (end - 1) // chunk_size
        expected_parts: list[bytes] = []
        blocks_checked = 0
        bytes_hashed = 0

        for index in range(first_index, last_index + 1):
            meta = by_index.get(index)
            if meta is None:
                return FinalCheck(
                    ok=False,
                    mode="chunk_digests",
                    reason=REASON_BASIS_MISSING,
                    message=f"分块摘要依据缺失：chunks.json 缺少位置块 index={index}（覆盖 [{index * chunk_size},…)）",
                    basis=basis_file,
                    blocks_checked=blocks_checked,
                    bytes_hashed=bytes_hashed,
                    first_bad_block=index,
                )
            offset = int(meta["offset"])
            size = int(meta["size"])
            wanted = str(meta["sha256"])

            # 块按原录像位置落在唯一一个数据片内（chunk_size 整除片长）。
            stripe = offset // self.stripe_size
            within_stripe = offset - stripe * self.stripe_size
            data_k = within_stripe // self.shard_size
            if data_k not in (0, 1):
                return FinalCheck(
                    ok=False,
                    mode="chunk_digests",
                    reason=REASON_FINAL_MISMATCH,
                    message=f"位置块 {index} 的偏移 {offset} 落在数据区之外（几何异常）",
                    basis=basis_file,
                    first_bad_block=index,
                )
            shard_key = f"{stripe}:data{data_k}"
            shard = verified.get(shard_key)
            if shard is None:
                return FinalCheck(
                    ok=False,
                    mode="chunk_digests",
                    reason=REASON_BASIS_MISSING,
                    message=(
                        f"终验所需片 {shard_key} 不在本次取回并通过校验的片集合中；"
                        "新归档终验只允许使用本次取回已获得的片与校验资料"
                    ),
                    basis=basis_file,
                    blocks_checked=blocks_checked,
                    bytes_hashed=bytes_hashed,
                    first_bad_block=index,
                )

            shard_global_start = stripe * self.stripe_size + data_k * self.shard_size
            in_shard = offset - shard_global_start
            block = shard[in_shard : in_shard + size]
            if len(block) != size:
                return FinalCheck(
                    ok=False,
                    mode="chunk_digests",
                    reason=REASON_FINAL_MISMATCH,
                    message=f"从本次取回的片 {shard_key} 截取位置块 {index} 时长度不足",
                    basis=basis_file,
                    blocks_checked=blocks_checked,
                    bytes_hashed=bytes_hashed,
                    first_bad_block=index,
                )

            block_digest = sha256_bytes(block)
            blocks_checked += 1
            bytes_hashed += len(block)
            if block_digest != wanted:
                return FinalCheck(
                    ok=False,
                    mode="chunk_digests",
                    reason=REASON_FINAL_MISMATCH,
                    message=(
                        f"按原录像位置 [{offset},{offset + size}) 核对分块 {index}："
                        "SHA-256 与 chunks.json 不符，该片内容或位置不可信，终验拦截"
                    ),
                    basis=basis_file,
                    blocks_checked=blocks_checked,
                    bytes_hashed=bytes_hashed,
                    actual_sha256=block_digest,
                    reference_sha256=wanted,
                    first_bad_block=index,
                )

            # 该块与请求区间的交集（首尾块可能只取一部分）。
            intersect_lo = max(start, offset)
            intersect_hi = min(end, offset + size)
            expected_parts.append(block[intersect_lo - offset : intersect_hi - offset])

        expected_bytes = b"".join(expected_parts)
        reference_sha = sha256_bytes(expected_bytes)
        actual_sha = sha256_bytes(result_bytes)
        if len(expected_bytes) != len(result_bytes) or expected_bytes != result_bytes:
            return FinalCheck(
                ok=False,
                mode="chunk_digests",
                reason=REASON_FINAL_MISMATCH,
                message=(
                    f"待下载字节与按录像位置锚定的 {blocks_checked} 个分块拼接结果不一致："
                    "即使各片摘要均通过，仍判定为拼接错序或片内错位，终验拦截、禁止下载"
                ),
                basis=basis_file,
                blocks_checked=blocks_checked,
                bytes_hashed=bytes_hashed,
                actual_sha256=actual_sha,
                reference_sha256=reference_sha,
            )

        return FinalCheck(
            ok=True,
            mode="chunk_digests",
            message=(
                f"新归档位置终验通过：{blocks_checked} 个分块（{bytes_hashed} B）摘要全部相符，"
                f"区间 [{start},{end}) 的 {end - start} B 待下载字节与原录像位置逐字节一致"
            ),
            basis=basis_file,
            blocks_checked=blocks_checked,
            bytes_hashed=bytes_hashed,
            actual_sha256=actual_sha,
            reference_sha256=reference_sha,
        )
