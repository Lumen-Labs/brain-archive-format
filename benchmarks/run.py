import argparse
import hashlib
import json
import platform
import shutil
import statistics
import tempfile
import time
import uuid
from pathlib import Path

import numpy as np
import orjson
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard
from fastcdc import fastcdc

from brain_archive import Repository

parser = argparse.ArgumentParser()
parser.add_argument("--data", type=Path, default=Path("benchmarks/data"))
parser.add_argument("--output", type=Path, default=Path("benchmarks/results.json"))
parser.add_argument("--days", type=int, default=30)
arguments = parser.parse_args()

VECTORS = np.load(arguments.data / "vectors.npy")
TEXTS = pq.read_table(arguments.data / "texts.parquet")["text"].to_pylist()
RNG = np.random.default_rng(20261227)
IDS = [str(uuid.UUID(bytes=RNG.bytes(16), version=4)) for _ in TEXTS]
ZSTD = zstandard.ZstdCompressor(level=3)


def parquet(table, **options):
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression_level=3 if options.get("compression") == "zstd" else None, **options)
    return sink.getvalue().to_pybytes()


def list_table(matrix):
    size = matrix.shape[1]
    offsets = pa.array(np.arange(0, matrix.size + 1, size), pa.int32())
    return pa.table({"v": pa.ListArray.from_arrays(offsets, pa.array(matrix.ravel()))})


def fixed_table(matrix):
    width = matrix.shape[1] * matrix.dtype.itemsize
    data = pa.Array.from_buffers(
        pa.binary(width), len(matrix), [None, pa.py_buffer(matrix.tobytes())]
    )
    return pa.table({"v": data})


def read_list(data):
    column = pq.read_table(pa.BufferReader(data))["v"].combine_chunks()
    return column.flatten().to_numpy().reshape(len(column), -1)


def read_fixed(data):
    column = pq.read_table(pa.BufferReader(data))["v"].combine_chunks()
    return np.frombuffer(column.buffers()[1], "<f4").reshape(len(column), -1)


def timed(function, *values):
    durations = []
    for _ in range(5):
        start = time.perf_counter()
        result = function(*values)
        durations.append(time.perf_counter() - start)
    return result, statistics.median(durations)


def json_lines(matrix):
    return b"\n".join(orjson.dumps(row, option=orjson.OPT_SERIALIZE_NUMPY) for row in matrix)


def read_json_lines(data):
    return np.array([orjson.loads(line) for line in data.split(b"\n")], "<f4")


def vector_encodings():
    split = {"use_dictionary": False, "write_statistics": False}
    options = {
        "json_lines": (json_lines, read_json_lines),
        "json_lines_zstd": (
            lambda m: ZSTD.compress(json_lines(m)),
            lambda d: read_json_lines(zstandard.decompress(d)),
        ),
        "raw_float32": (lambda m: m.tobytes(), lambda d: np.frombuffer(d, "<f4").reshape(VECTORS.shape)),
        "raw_float32_zstd": (
            lambda m: ZSTD.compress(m.tobytes()),
            lambda d: np.frombuffer(zstandard.decompress(d), "<f4").reshape(VECTORS.shape),
        ),
        "parquet_fixed_zstd": (
            lambda m: parquet(fixed_table(m), compression="zstd", **split), read_fixed,
        ),
        "parquet_fixed_split_zstd": (
            lambda m: parquet(
                fixed_table(m), compression="zstd", column_encoding={"v": "BYTE_STREAM_SPLIT"}, **split
            ),
            read_fixed,
        ),
        "parquet_list_zstd": (
            lambda m: parquet(list_table(m), compression="zstd", **split), read_list,
        ),
        "parquet_list_split_zstd": (
            lambda m: parquet(
                list_table(m),
                compression="zstd",
                column_encoding={"v.list.element": "BYTE_STREAM_SPLIT"},
                **split,
            ),
            read_list,
        ),
    }
    results = {}
    for name, (encode, decode) in options.items():
        data, wrote = timed(encode, VECTORS)
        back, read = timed(decode, data)
        results[name] = {
            "bytes": len(data),
            "ratio_to_raw": round(len(data) / VECTORS.nbytes, 4),
            "encode_seconds": round(wrote, 4),
            "decode_seconds": round(read, 4),
            "bit_exact": back.tobytes() == VECTORS.tobytes(),
        }
    return results


def top_ten(matrix, queries):
    scores = matrix[queries] @ matrix.T
    scores[np.arange(len(queries)), queries] = -np.inf
    return np.argsort(-scores, axis=1)[:, :10]


def lossy_vectors():
    queries = RNG.choice(len(VECTORS), 1000, replace=False)
    exact = top_ten(VECTORS, queries)
    scale = np.abs(VECTORS).max()
    variants = {
        "float16": (VECTORS.astype("<f2"), lambda m: m.astype("<f4")),
        "int8_global_scale": (
            np.round(VECTORS / scale * 127).astype("i1"), lambda m: m.astype("<f4") * scale / 127,
        ),
    }
    results = {}
    for name, (stored, restore) in variants.items():
        found = top_ten(restore(stored), queries)
        overlap = [len(set(a) & set(b)) / 10 for a, b in zip(exact, found)]
        results[name] = {
            "zstd_ratio_to_raw": round(len(ZSTD.compress(stored.tobytes())) / VECTORS.nbytes, 4),
            "top10_overlap_mean": round(float(np.mean(overlap)), 5),
            "queries_with_changed_top10_set": int(sum(value < 1 for value in overlap)),
            "queries": len(queries),
        }
    return results


def initial_brain(size):
    chunks = {IDS[i]: {"id": IDS[i], "text": TEXTS[i], "props": {"position": i}} for i in range(size)}
    vectors = {IDS[i]: {"id": IDS[i], "owner": IDS[i], "embedding": VECTORS[i], "props": {}} for i in range(size)}
    return {"chunks": chunks, "vectors.chunks": vectors}


def evolve(brain, cursor, appended, modified, deleted):
    keys = list(brain["chunks"])
    chosen = RNG.choice(len(keys), modified + deleted, replace=False)
    for position in chosen[:deleted]:
        for rows in brain.values():
            del rows[keys[position]]
    for position in chosen[deleted:]:
        key = keys[position]
        text = brain["chunks"][key]["text"] + " (edited)"
        brain["chunks"][key] = {**brain["chunks"][key], "text": text}
        noisy = VECTORS[RNG.integers(len(VECTORS))]
        brain["vectors.chunks"][key] = {**brain["vectors.chunks"][key], "embedding": noisy}
    for i in range(cursor, cursor + appended):
        for name, rows in initial_brain_row(i).items():
            brain[name][IDS[i]] = rows
    return cursor + appended


def initial_brain_row(i):
    return {
        "chunks": {"id": IDS[i], "text": TEXTS[i], "props": {"position": i}},
        "vectors.chunks": {"id": IDS[i], "owner": IDS[i], "embedding": VECTORS[i], "props": {}},
    }


def full_files(brain, chunked):
    options = {"compression": "zstd", "use_content_defined_chunking": chunked}
    chunks = list(brain["chunks"].values())
    text = pa.table({"id": [r["id"] for r in chunks], "text": [r["text"] for r in chunks]})
    rows = list(brain["vectors.chunks"].values())
    vectors = list_table(np.stack([r["embedding"] for r in rows])).append_column(
        "id", pa.array([r["id"] for r in rows])
    )
    encoding = {"use_dictionary": False, "column_encoding": {"v.list.element": "BYTE_STREAM_SPLIT"}}
    return [parquet(text, use_dictionary=False, **options), parquet(vectors, **encoding, **options)]


def add_chunks(store, files):
    for data in files:
        for chunk in fastcdc(data, 16384, 65536, 262144, fat=True):
            store[hashlib.sha256(chunk.data).digest()] = chunk.length


def incremental():
    size = 9000
    daily = {"appended": 90, "modified": 18, "deleted": 9}
    brain, cursor = initial_brain(size), size
    folder = Path(tempfile.mkdtemp())
    repository = Repository(folder)
    space = {
        "stream": "vectors.chunks", "owner": "chunks", "model": "BAAI/bge-base-en-v1.5",
        "dimensions": VECTORS.shape[1], "metric": "cosine", "dtype": "float32",
    }
    stamp = "2026-12-27T00:00:00Z"
    parent, full, plain, chunked, segments, elapsed = None, 0, {}, {}, 0, []
    for day in range(arguments.days):
        if day:
            cursor = evolve(brain, cursor, **daily)
        files = full_files(brain, False)
        full += sum(map(len, files))
        add_chunks(plain, files)
        add_chunks(chunked, full_files(brain, True))
        start = time.perf_counter()
        parent = repository.write_brain(
            {
                "chunks": ("chunks", lambda: iter(brain["chunks"].values())),
                "vectors.chunks": ("vectors", lambda: iter(brain["vectors.chunks"].values())),
            },
            source={"system": "benchmark", "version": "1"},
            brain={"name": "beam"},
            consistency={"level": "snapshot", "started_at": stamp, "finished_at": stamp},
            spaces=[space], parent=parent, created_at=stamp,
        )
        elapsed.append(time.perf_counter() - start)
    start = time.perf_counter()
    repository.verify(parent)
    verified = time.perf_counter() - start
    manifest = repository.manifest(parent)
    segments = {s["name"]: len(s["segments"]) for s in manifest["streams"]}
    archive = sum(p.stat().st_size for p in folder.rglob("*") if p.is_file())
    latest = sum(s["bytes"] for stream in manifest["streams"] for s in stream["segments"])
    shutil.rmtree(folder)
    last = sum(map(len, full_files(brain, False)))
    totals = {
        "independent_full_exports": full,
        "chunk_store_over_plain_parquet": sum(plain.values()),
        "chunk_store_over_cdc_parquet": sum(chunked.values()),
        "brain_archive_delta_segments": archive,
    }
    return {
        "initial_records": size,
        "final_records": len(brain["chunks"]),
        "daily_change": daily,
        "snapshots_retained": arguments.days,
        "one_full_export_bytes": last,
        "stored_bytes": totals,
        "relative_to_one_full_export": {k: round(v / last, 3) for k, v in totals.items()},
        "latest_snapshot_closure_bytes": latest,
        "segments_in_latest_snapshot": segments,
        "snapshot_seconds_median": round(statistics.median(elapsed), 3),
        "verify_latest_seconds": round(verified, 3),
    }


results = {
    "environment": {
        "machine": platform.machine(), "system": platform.system(), "python": platform.python_version(),
        "pyarrow": pa.__version__, "numpy": np.__version__,
    },
    "data": {
        "texts": "Mohammadta/BEAM 1M split, deduplicated turns", "model": "BAAI/bge-base-en-v1.5",
        "rows": len(TEXTS), "dimensions": VECTORS.shape[1], "raw_vector_bytes": VECTORS.nbytes,
        "raw_text_bytes": sum(len(t.encode()) for t in TEXTS),
    },
    "vector_encodings": vector_encodings(),
    "lossy_vectors": lossy_vectors(),
    "incremental": incremental(),
}
arguments.output.write_text(json.dumps(results, indent=2) + "\n")
print(json.dumps(results, indent=2))
