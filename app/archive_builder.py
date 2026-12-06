"""冷库样例归档生成器。

支持两种归档布局（``layout``）：

* ``shardonly``（v2，**新归档默认**）：只落条带片与校验资料——
  - ``shards/stripe_XXXX_data0.bin``、``_data1.bin``：每条带两份数据片；
  - ``shards/stripe_XXXX_parity.bin``：一份 XOR 校验片（``parity = data0 XOR data1``）；
  - 每片的标准 ``.sha256`` 侧车摘要；
  - ``chunks.json``：按**原录像全局字节位置**锚定的更细分块（默认 4 KiB）
    SHA-256 摘要，是新归档终验的权威依据；
  - ``manifest.json``：每片路径/偏移/长度/SHA-256、几何参数、整段录像摘要
    （仅摘要值，不含录像字节）。
  该布局**不生成也不保存** ``sample_video.bin`` 整份录像副本：冷库盘上的
  数据片本身已覆盖整段录像。

* ``legacy``（v1，旧归档兼容）：在 shardonly 全部内容之外额外保存
  ``sample_video.bin`` 整份录像；引擎对旧归档用“原录像对应区间”做终验。

样例录像本身是确定性字节流（固定种子 ``20261205``）：32 字节文件头 +
若干 ``FRM1`` 帧头与确定性伪随机帧载荷，总大小恰好等于
``stripe_count * 2 * shard_size``，条带/分片无尾填充。

落盘后所有归档文件置为只读（0o444），模拟“归档只读”。运行期的延迟/损坏/
拼接故障注入只发生在任务读路径/组装路径，绝不改写这些文件。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import struct
import sys
from pathlib import Path
from typing import Any

DEFAULT_SHARD_SIZE = 64 * 1024  # 64 KiB
DEFAULT_STRIPE_COUNT = 12       # 12 条带 -> 录像 12 * 2 * 64KiB = 1.5 MiB
DEFAULT_CHUNK_SIZE = 4 * 1024   # 4 KiB 位置锚定分块（整除片长，终验只处理覆盖块）
VIDEO_MAGIC = b"COLDVID1"
FRAME_MAGIC = b"FRM1"
_HEADER_STRUCT = struct.Struct("<8sIIQQ")  # magic, version, shard_size, stripe_count, total
_FRAME_STRUCT = struct.Struct("<4sII")     # magic, frame_index, payload_len

FORMAT_V2 = "cold-video-stripes-v2-shardonly"
FORMAT_V1 = "cold-video-stripes-v1"
LAYOUT_SHARDONLY = "shardonly"
LAYOUT_LEGACY = "legacy"
LAYOUTS = (LAYOUT_SHARDONLY, LAYOUT_LEGACY)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def xor_bytes(a: bytes, b: bytes) -> bytes:
    """等长字节串逐字节 XOR。"""
    if len(a) != len(b):
        raise ValueError(f"XOR 输入长度不一致: {len(a)} != {len(b)}")
    return bytes(x ^ y for x, y in zip(a, b))


def _generate_video(total: int, shard_size: int, stripe_count: int, seed: int = 20261205) -> bytes:
    """生成带帧结构的确定性录像字节流，长度严格等于 total。"""
    header = _HEADER_STRUCT.pack(
        VIDEO_MAGIC, 1, shard_size, stripe_count, total
    )
    if len(header) != _HEADER_STRUCT.size:
        raise RuntimeError("文件头长度计算异常")

    rng = random.Random(seed)
    out = bytearray(header)
    frame_payload = 4096
    frame_index = 0

    while len(out) < total:
        remaining = total - len(out)
        frame_head_len = _FRAME_STRUCT.size + frame_payload
        if remaining >= frame_head_len:
            payload = rng.randbytes(frame_payload)
            out += _FRAME_STRUCT.pack(FRAME_MAGIC, frame_index, frame_payload)
            out += payload
            frame_index += 1
        else:
            # 末尾不足一帧：用确定性字节补齐到精确长度
            out += rng.randbytes(remaining)

    if len(out) != total:
        raise RuntimeError(f"录像长度不符: {len(out)} != {total}")
    return bytes(out)


def _make_readonly(path: Path) -> None:
    try:
        os.chmod(path, 0o444)
    except OSError:
        # 某些文件系统（如挂载卷）不支持权限位，忽略；应用以只读方式打开即可。
        pass


def _writable_if_exists(path: Path) -> None:
    """重建前放开只读位，避免覆盖失败。"""
    if path.exists():
        try:
            os.chmod(path, 0o644)
        except OSError:
            pass


def _build_chunk_digests(video: bytes, chunk_size: int) -> list[dict[str, Any]]:
    """按原录像全局位置切分并计算每块 SHA-256（位置锚定终验依据）。"""
    chunks: list[dict[str, Any]] = []
    for index, offset in enumerate(range(0, len(video), chunk_size)):
        block = video[offset : offset + chunk_size]
        chunks.append(
            {
                "index": index,
                "offset": offset,
                "size": len(block),
                "sha256": sha256_bytes(block),
            }
        )
    return chunks


def build_archive(
    root: str | Path,
    shard_size: int = DEFAULT_SHARD_SIZE,
    stripe_count: int = DEFAULT_STRIPE_COUNT,
    force: bool = False,
    layout: str = LAYOUT_SHARDONLY,
    chunk_size: int | None = None,
) -> dict[str, Any]:
    """在 ``root`` 下构建（或复用）归档，返回 manifest 字典。

    ``layout="shardonly"``（默认）只写条带片与校验资料，不写整份录像；
    ``layout="legacy"`` 额外写 ``sample_video.bin`` 供旧路径终验。
    """
    root = Path(root)
    shards_dir = root / "shards"
    manifest_path = root / "manifest.json"

    if manifest_path.exists() and not force:
        return json.loads(manifest_path.read_text(encoding="utf-8"))

    if layout not in LAYOUTS:
        raise ValueError(f"未知归档布局 {layout!r}，应为 {LAYOUTS}")
    if shard_size <= 0 or stripe_count <= 0:
        raise ValueError("shard_size 与 stripe_count 必须为正整数")

    if chunk_size is None:
        # 小几何测试归档取 min(4KiB, 片长)，保证分块不跨片边界。
        chunk_size = min(DEFAULT_CHUNK_SIZE, shard_size)
    if chunk_size <= 0:
        raise ValueError("chunk_size 必须为正整数")
    if shard_size % chunk_size != 0:
        raise ValueError(
            f"chunk_size={chunk_size} 必须整除 shard_size={shard_size}，"
            "以保证位置分块不跨越数据片边界"
        )

    root.mkdir(parents=True, exist_ok=True)
    shards_dir.mkdir(parents=True, exist_ok=True)

    stripe_size = 2 * shard_size
    video_size = stripe_size * stripe_count
    video_name = "sample_video.bin"
    video_path = root / video_name
    chunk_file_name = "chunks.json"
    chunk_path = root / chunk_file_name

    video = _generate_video(video_size, shard_size, stripe_count)
    video_digest = sha256_bytes(video)

    if layout == LAYOUT_LEGACY:
        # 旧布局：保存整份录像副本（只读）。
        _writable_if_exists(video_path)
        video_path.write_bytes(video)
        _make_readonly(video_path)
    else:
        # 新布局：绝不保留整份录像副本；若目标目录残留旧副本则删除。
        if video_path.exists():
            _writable_if_exists(video_path)
            video_path.unlink()

    shards_meta: dict[str, dict[str, Any]] = {}

    for stripe in range(stripe_count):
        base = stripe * stripe_size
        data0 = video[base : base + shard_size]
        data1 = video[base + shard_size : base + stripe_size]
        parity = xor_bytes(data0, data1)
        pieces = (
            ("data0", data0, base),
            ("data1", data1, base + shard_size),
            ("parity", parity, base),
        )
        for role, payload, offset in pieces:
            filename = f"stripe_{stripe:04d}_{role}.bin"
            path = shards_dir / filename
            _writable_if_exists(path)
            path.write_bytes(payload)
            _make_readonly(path)
            digest = sha256_bytes(payload)
            # 每片一份标准 sha256sum 侧车摘要（可 `sha256sum -c` 校验）
            digest_file = f"{filename}.sha256"
            digest_path = shards_dir / digest_file
            _writable_if_exists(digest_path)
            digest_path.write_text(f"{digest}  {filename}\n", encoding="utf-8")
            _make_readonly(digest_path)
            key = f"{stripe}:{role}"
            shards_meta[key] = {
                "key": key,
                "stripe": stripe,
                "role": role,
                "file": f"shards/{filename}",
                "digest_file": f"shards/{digest_file}",
                "offset_in_video": offset,
                "size": len(payload),
                "sha256": digest,
            }

    # 位置锚定的细分块摘要：终验时按请求区间覆盖的块逐一核对，
    # 短区间只需处理相交的少量分块（默认 4 KiB 粒度）。
    chunk_entries = _build_chunk_digests(video, chunk_size)
    chunk_basis = {
        "format": "cold-video-chunk-digests-v1",
        "description": (
            "Position-anchored SHA-256 digest blocks of the original recording; "
            "chunk i covers [i*chunk_size, min((i+1)*chunk_size, video_size)). "
            "Used by final verification of shard-only archives."
        ),
        "chunk_size": chunk_size,
        "video_size": video_size,
        "chunk_count": len(chunk_entries),
        "chunks": chunk_entries,
    }
    _writable_if_exists(chunk_path)
    chunk_path.write_text(
        json.dumps(chunk_basis, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    _make_readonly(chunk_path)
    chunk_sidecar = root / f"{chunk_file_name}.sha256"
    _writable_if_exists(chunk_sidecar)
    chunk_sidecar.write_text(f"{sha256_bytes(chunk_path.read_bytes())}  {chunk_file_name}\n", encoding="utf-8")
    _make_readonly(chunk_sidecar)

    if layout == LAYOUT_SHARDONLY:
        manifest: dict[str, Any] = {
            "format": FORMAT_V2,
            "layout": LAYOUT_SHARDONLY,
            "description": (
                "Shard-only cold-storage archive: 2 data shards + 1 XOR parity shard "
                "per stripe plus position-anchored chunk digests; no full recording copy"
            ),
            "final_verify_mode": "chunk_digests",
            "video_file": None,
            "video_size": video_size,
            "video_sha256": video_digest,
            "shard_size": shard_size,
            "data_shards_per_stripe": 2,
            "stripe_size": stripe_size,
            "stripe_count": stripe_count,
            "chunk_digest_file": chunk_file_name,
            "chunk_size": chunk_size,
            "chunk_count": len(chunk_entries),
            "parity_rule": "parity = data0 XOR data1; any one shard of a stripe can be rebuilt from the other two",
            "final_verify_rule": (
                "Final verification rebuilds the requested interval from this retrieval's "
                "verified shards, checks every intersecting position-anchored chunk digest, "
                "and compares the downloaded bytes against the canonical positional blocks; "
                "missing basis or any mismatch fails the job and blocks download."
            ),
            "shards": shards_meta,
        }
    else:
        manifest = {
            "format": FORMAT_V1,
            "layout": LAYOUT_LEGACY,
            "description": "Legacy archive: full sample_video.bin plus stripe shards and digests",
            "final_verify_mode": "source_video",
            "video_file": video_name,
            "video_size": video_size,
            "video_sha256": video_digest,
            "shard_size": shard_size,
            "data_shards_per_stripe": 2,
            "stripe_size": stripe_size,
            "stripe_count": stripe_count,
            "chunk_digest_file": chunk_file_name,
            "chunk_size": chunk_size,
            "chunk_count": len(chunk_entries),
            "parity_rule": "parity = data0 XOR data1; any one shard of a stripe can be rebuilt from the other two",
            "final_verify_rule": "Legacy archives final-verify the assembled interval against the corresponding slice of sample_video.bin",
            "shards": shards_meta,
        }

    _writable_if_exists(manifest_path)
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    _make_readonly(manifest_path)
    return manifest


def ensure_archive(root: str | Path, **kwargs: Any) -> dict[str, Any]:
    """应用启动时调用：清单缺失才构建（默认新布局 shardonly），已有归档直接复用。"""
    root = Path(root)
    if (root / "manifest.json").exists():
        return json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    return build_archive(root, **kwargs)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="生成冷库录像条带归档")
    parser.add_argument("--root", default="archive", help="归档目录（默认 ./archive）")
    parser.add_argument("--shard-size", type=int, default=DEFAULT_SHARD_SIZE, help="单片字节数")
    parser.add_argument("--stripes", type=int, default=DEFAULT_STRIPE_COUNT, help="条带数")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE,
                        help="位置锚定分块字节数（须整除片长，默认 4096）")
    parser.add_argument("--layout", choices=LAYOUTS, default=LAYOUT_SHARDONLY,
                        help="shardonly=仅条带片+校验资料（默认，无整份录像）；legacy=额外保存 sample_video.bin")
    parser.add_argument("--force", action="store_true", help="覆盖重建")
    args = parser.parse_args(argv)

    manifest = build_archive(
        args.root,
        shard_size=args.shard_size,
        stripe_count=args.stripes,
        chunk_size=args.chunk_size,
        layout=args.layout,
        force=args.force,
    )
    video_copy = "yes" if manifest.get("video_file") else "no"
    print(
        f"archive ready: root={args.root} layout={manifest['layout']} "
        f"video={manifest['video_size']}B video_copy={video_copy} "
        f"stripes={manifest['stripe_count']} shards={len(manifest['shards'])} "
        f"chunks={manifest.get('chunk_count')} chunk_size={manifest.get('chunk_size')} "
        f"final_verify={manifest.get('final_verify_mode')} "
        f"video_sha256={manifest['video_sha256'][:16]}..."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
