import hashlib
import json

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .canonical import canonical_bytes, decode_value, encode_value

KINDS = {
    "chunks": ("text",),
    "observations": ("text",),
    "documents": (),
    "changes": (),
    "nodes": ("name", "labels"),
    "edges": ("type", "source", "target"),
    "vectors": ("owner", "embedding"),
}
RECORD_DOMAIN = b"brain-archive/record/1\x00"
STREAM_DOMAIN = b"brain-archive/stream/1\x00"
MAX_SEGMENT_BYTES = 2**31


class ArchiveError(ValueError):
    pass


def vector_array(value):
    array = np.asarray(value, dtype="<f4")
    if array.ndim != 1 or not np.isfinite(array).all():
        raise ArchiveError("embedding must be a finite one-dimensional float32 vector")
    return array


def normalize(kind, record):
    if kind not in KINDS:
        raise ArchiveError(f"unknown record kind: {kind}")
    expected = {"id", "props", *KINDS[kind]}
    if unexpected := set(record) - expected:
        raise ArchiveError(f"unexpected fields for {kind}: {sorted(unexpected)}")
    if not isinstance(record.get("id"), str) or not record["id"]:
        raise ArchiveError("record id must be a non-empty string")
    row = {"id": record["id"]}
    for field in KINDS[kind]:
        value = record.get(field)
        if field == "embedding":
            row[field] = vector_array(value)
        elif field == "labels":
            row[field] = sorted(set(value or []))
        elif not isinstance(value, str):
            raise ArchiveError(f"{kind}.{field} must be a string")
        else:
            row[field] = value
    row["props"] = canonical_bytes(encode_value(record.get("props") or {}))
    row["digest"] = record_digest(kind, row)
    return row


def record_digest(kind, row):
    typed = [row[field] for field in KINDS[kind] if field != "embedding"]
    hasher = hashlib.sha256(RECORD_DOMAIN + kind.encode() + b"\x00")
    hasher.update(canonical_bytes([row["id"], *typed]))
    hasher.update(b"\x00" + row["props"])
    if "embedding" in KINDS[kind]:
        hasher.update(b"\x00" + row["embedding"].tobytes())
    return hasher.digest()


def stream_digest(digests):
    hasher = hashlib.sha256(STREAM_DOMAIN)
    for digest in digests:
        hasher.update(digest)
    return hasher.hexdigest()


def row_size(kind, row):
    size = len(row["id"]) + len(row["props"])
    for field in KINDS[kind]:
        value = row[field]
        size += value.nbytes if field == "embedding" else sum(map(len, value))
    return size


def _schema(kind):
    types = {"labels": pa.list_(pa.string()), "embedding": pa.list_(pa.float32())}
    fields = [pa.field("id", pa.string(), False)]
    fields += [pa.field(f, types.get(f, pa.string()), False) for f in KINDS[kind]]
    fields += [
        pa.field("props", pa.string(), False),
        pa.field("digest", pa.binary(32), False),
    ]
    return pa.schema(fields)


def _table(kind, rows):
    columns = {}
    for field in _schema(kind):
        values = [row[field.name] for row in rows]
        if field.name == "props":
            values = [value.decode("utf-8") for value in values]
        if field.name == "embedding":
            lengths = [len(value) for value in values]
            offsets = pa.array(np.cumsum([0, *lengths]), pa.int32())
            flat = np.concatenate(values) if values else np.empty(0, "<f4")
            columns[field.name] = pa.ListArray.from_arrays(offsets, pa.array(flat))
        else:
            columns[field.name] = pa.array(values, field.type)
    return pa.Table.from_pydict(columns, schema=_schema(kind))


def write_segment(kind, rows):
    table = _table(kind, sorted(rows, key=lambda row: row["id"].encode("utf-8")))
    return _write(table, "embedding" in KINDS[kind])


def write_tombstones(ids):
    table = pa.table({"id": pa.array(sorted(ids, key=str.encode), pa.string())})
    return _write(table, False)


def _write(table, has_vectors):
    sink = pa.BufferOutputStream()
    options = {"compression": "zstd", "compression_level": 3}
    if has_vectors:
        options["use_dictionary"] = False
        options["write_statistics"] = ["id"]
        options["column_encoding"] = {"embedding.list.element": "BYTE_STREAM_SPLIT"}
    else:
        options["use_dictionary"] = [c for c in ("type", "labels.list.element") if c.split(".")[0] in table.column_names]
    pq.write_table(table, sink, **options)
    return sink.getvalue().to_pybytes()


def _open(data):
    try:
        file = pq.ParquetFile(pa.BufferReader(data))
    except pa.ArrowException as error:
        raise ArchiveError("invalid segment") from error
    metadata = file.metadata
    groups = (metadata.row_group(i) for i in range(metadata.num_row_groups))
    if sum(group.total_byte_size for group in groups) > MAX_SEGMENT_BYTES:
        raise ArchiveError("segment exceeds the size limit")
    return file


def read_index(data):
    table = _open(data).read(columns=["id", "digest"])
    return zip(table["id"].to_pylist(), table["digest"].to_pylist())


def read_tombstones(data):
    return _open(data).read(columns=["id"])["id"].to_pylist()


def read_segment(kind, data):
    table = _open(data).read()
    if table.schema.names != _schema(kind).names:
        raise ArchiveError(f"segment columns do not match kind {kind}")
    for batch in table.to_batches(max_chunksize=1024):
        columns = {}
        for name in batch.schema.names:
            column = batch.column(name)
            if name == "embedding":
                flat = column.flatten().to_numpy(zero_copy_only=False)
                offsets = column.offsets.to_numpy() - column.offsets[0].as_py()
                columns[name] = [
                    flat[offsets[i] : offsets[i + 1]] for i in range(len(column))
                ]
            else:
                columns[name] = column.to_pylist()
        for position in range(batch.num_rows):
            row = {name: values[position] for name, values in columns.items()}
            row["props"] = row["props"].encode("utf-8")
            yield row


def to_record(kind, row):
    record = {"id": row["id"], **{field: row[field] for field in KINDS[kind]}}
    record["props"] = decode_value(json.loads(row["props"]))
    return record
