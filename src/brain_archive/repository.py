import hashlib
import json
import os
import re
import tarfile
import tempfile
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path

import jsonschema

from .canonical import canonical_bytes, sha256_hex
from .index import open_index
from .segments import (
    ArchiveError,
    normalize,
    read_index,
    read_segment,
    read_tombstones,
    record_digest,
    row_size,
    stream_digest,
    to_record,
    write_segment,
    write_tombstones,
)

FORMAT = "brain-archive"
VERSION = "0.2"
BLOCK = 1024 * 1024
MEMBER = re.compile(r"(objects/[0-9a-f]{2}/[0-9a-f]{64}|snapshots/[0-9a-f]{64}\.json)")
SCHEMA = json.loads((Path(__file__).parent / "manifest.schema.json").read_text())


def _batches(items, size):
    items = iter(items)
    while batch := list(islice(items, size)):
        yield batch


class Repository:
    def __init__(self, root):
        self.root = Path(root)

    def _object_path(self, digest):
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ArchiveError("invalid object digest")
        return self.root / "objects" / digest[:2] / digest

    def _publish(self, path, blocks, expected):
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=path.parent)
        try:
            hasher = hashlib.sha256()
            with os.fdopen(handle, "wb") as stream:
                for block in blocks:
                    hasher.update(block)
                    stream.write(block)
                stream.flush()
                os.fsync(stream.fileno())
            if hasher.hexdigest() != expected:
                raise ArchiveError(f"corrupt file: {path.name}")
            os.replace(temporary, path)
        except BaseException:
            os.unlink(temporary)
            raise

    def put_object(self, data):
        digest = sha256_hex(data)
        path = self._object_path(digest)
        if not path.exists():
            self._publish(path, [data], digest)
        return digest

    def get_object(self, digest):
        path = self._object_path(digest)
        if not path.is_file():
            raise ArchiveError(f"missing object {digest}")
        data = path.read_bytes()
        if sha256_hex(data) != digest:
            raise ArchiveError(f"corrupt object {digest}")
        return data

    def snapshots(self):
        return sorted(path.stem for path in (self.root / "snapshots").glob("*.json"))

    def manifest(self, snapshot_id):
        if not re.fullmatch(r"[0-9a-f]{64}", snapshot_id):
            raise ArchiveError("invalid snapshot id")
        path = self.root / "snapshots" / f"{snapshot_id}.json"
        if not path.is_file():
            raise ArchiveError(f"missing snapshot {snapshot_id}")
        data = path.read_bytes()
        if sha256_hex(data) != snapshot_id:
            raise ArchiveError(f"corrupt manifest {snapshot_id}")
        manifest = json.loads(data)
        self._check(manifest)
        return manifest

    def _check(self, manifest):
        jsonschema.validate(manifest, SCHEMA)
        if manifest["kind"] != "brain":
            return
        names = [stream["name"] for stream in manifest["streams"]]
        spaces = [space["stream"] for space in manifest["spaces"]]
        vectors = [s["name"] for s in manifest["streams"] if s["kind"] == "vectors"]
        if len(set(names)) != len(names):
            raise ArchiveError("stream names must be unique")
        if sorted(spaces) != sorted(vectors):
            raise ArchiveError("each vector stream needs exactly one space")

    def _commit(self, manifest):
        self._check(manifest)
        data = canonical_bytes(manifest)
        snapshot_id = sha256_hex(data)
        path = self.root / "snapshots" / f"{snapshot_id}.json"
        if not path.exists():
            self._publish(path, [data], snapshot_id)
        return snapshot_id

    def _open_index(self):
        self.root.mkdir(parents=True, exist_ok=True)
        return open_index(self.root)

    def _winners(self, index, segments):
        winners = index.table()
        for position, segment in enumerate(segments):
            data = self.get_object(segment["object"])
            if segment["op"] == "delete":
                winners.remove(read_tombstones(data))
            else:
                winners.put(read_index(data), position)
        return winners

    def _merged(self, kind, segments, winners):
        for position, segment in enumerate(segments):
            if segment["op"] == "delete":
                continue
            for row in read_segment(kind, self.get_object(segment["object"])):
                found = winners.get(row["id"])
                if found and found[1] == position:
                    yield row

    def _segment(self, op, data, rows):
        return {"op": op, "object": self.put_object(data), "bytes": len(data), "rows": rows}

    def _write_rows(self, kind, rows, segment_rows, segment_bytes):
        segments, buffer, size = [], [], 0
        for row in rows:
            buffer.append(row)
            size += row_size(kind, row)
            if len(buffer) >= segment_rows or size >= segment_bytes:
                segments.append(self._segment("put", write_segment(kind, buffer), len(buffer)))
                buffer, size = [], 0
        if buffer:
            segments.append(self._segment("put", write_segment(kind, buffer), len(buffer)))
        return segments

    def _write_stream(self, name, kind, source, previous, limits, max_delta, max_segments):
        base = previous["segments"] if previous else []
        with self._open_index() as index:
            known, live = self._winners(index, base), index.table()

            def changed():
                for record in source():
                    row = normalize(kind, record)
                    if not live.add(row["id"], row["digest"]):
                        raise ArchiveError(f"duplicate id in {name}: {row['id']}")
                    before = known.get(row["id"])
                    if before is None or before[0] != row["digest"]:
                        yield row

            segments = [*base, *self._write_rows(kind, changed(), *limits)]
            for removed in _batches(known.missing_from(live), limits[0]):
                segments.append(self._segment("delete", write_tombstones(removed), len(removed)))
            count = live.count()
            stored = sum(segment["rows"] for segment in segments)
            if base and (stored > count * (1 + max_delta) or len(segments) > max_segments):
                merged = self._merged(kind, segments, self._winners(index, segments))
                segments = self._write_rows(kind, merged, *limits)
            return {
                "name": name,
                "kind": kind,
                "count": count,
                "digest": stream_digest(live.digests()),
                "segments": segments,
            }

    def digest(self, kind, records):
        with self._open_index() as index:
            live = index.table()
            for record in records:
                row = normalize(kind, record)
                if not live.add(row["id"], row["digest"]):
                    raise ArchiveError(f"duplicate id: {row['id']}")
            return {"count": live.count(), "digest": stream_digest(live.digests())}

    def write_brain(
        self,
        streams,
        *,
        source,
        brain,
        consistency,
        spaces=(),
        excluded=(),
        parent=None,
        created_at=None,
        segment_rows=16384,
        segment_bytes=64 * 1024 * 1024,
        max_delta=0.3,
        max_segments=64,
    ):
        previous = self.manifest(parent) if parent else None
        before = {item["name"]: item for item in previous["streams"]} if previous else {}
        written = []
        for name, (kind, rows) in sorted(streams.items()):
            base = before.get(name)
            if base and base["kind"] != kind:
                raise ArchiveError(f"stream {name} changed kind")
            limits = (segment_rows, segment_bytes)
            written.append(
                self._write_stream(name, kind, rows, base, limits, max_delta, max_segments)
            )
        return self._commit(
            {
                "format": FORMAT,
                "version": VERSION,
                "kind": "brain",
                "created_at": created_at or datetime.now(timezone.utc).isoformat(),
                "parent": parent,
                "source": source,
                "brain": brain,
                "consistency": consistency() if callable(consistency) else consistency,
                "spaces": list(spaces),
                "excluded": list(excluded),
                "streams": written,
            }
        )

    def write_set(self, members, *, source, metadata=None, created_at=None):
        for member in members:
            if self.manifest(member["snapshot"])["kind"] != "brain":
                raise ArchiveError("set members must be brain snapshots")
        return self._commit(
            {
                "format": FORMAT,
                "version": VERSION,
                "kind": "set",
                "created_at": created_at or datetime.now(timezone.utc).isoformat(),
                "source": source,
                "members": list(members),
                "metadata": metadata or {},
            }
        )

    def read(self, snapshot_id, name):
        for stream in self.manifest(snapshot_id)["streams"]:
            if stream["name"] == name:
                break
        else:
            raise ArchiveError(f"unknown stream {name}")
        with self._open_index() as index:
            winners = self._winners(index, stream["segments"])
            for row in self._merged(stream["kind"], stream["segments"], winners):
                yield to_record(stream["kind"], row)

    def verify(self, snapshot_id):
        manifest = self.manifest(snapshot_id)
        if manifest["kind"] == "set":
            return {
                "kind": "set",
                "members": {m["name"]: self.verify(m["snapshot"]) for m in manifest["members"]},
            }
        spaces = {space["stream"]: space for space in manifest["spaces"]}
        with self._open_index() as index:
            identities, owners, report = {}, {}, {}
            endpoints = index.references()
            for stream in manifest["streams"]:
                name, kind = stream["name"], stream["kind"]
                live = identities[name] = index.table()
                if kind == "vectors":
                    owners[name] = index.references()
                winners = self._winners(index, stream["segments"])
                for row in self._merged(kind, stream["segments"], winners):
                    if record_digest(kind, row) != row["digest"]:
                        raise ArchiveError(f"record digest mismatch in {name}: {row['id']}")
                    if not live.add(row["id"], row["digest"]):
                        raise ArchiveError(f"duplicate id in {name}: {row['id']}")
                    if kind == "edges":
                        endpoints.add(row["source"], row["target"])
                    if kind == "vectors":
                        if len(row["embedding"]) != spaces[name]["dimensions"]:
                            raise ArchiveError(f"wrong vector dimension in {name}: {row['id']}")
                        if row["owner"]:
                            owners[name].add(row["owner"])
                count = live.count()
                if count != stream["count"] or stream_digest(live.digests()) != stream["digest"]:
                    raise ArchiveError(f"stream digest mismatch: {name}")
                report[name] = {"count": count, "digest": stream["digest"]}
            return {
                "kind": "brain",
                "streams": report,
                "dangling_edges": endpoints.dangling(identities.get("nodes")),
                "orphan_vectors": {
                    name: found.dangling(identities.get(spaces[name]["owner"]))
                    for name, found in owners.items()
                },
            }

    def references(self, snapshot_id):
        manifest = self.manifest(snapshot_id)
        if manifest["kind"] == "set":
            found = {f"snapshots/{snapshot_id}.json"}
            for member in manifest["members"]:
                found |= self.references(member["snapshot"])
            return found
        objects = {s["object"] for item in manifest["streams"] for s in item["segments"]}
        return {f"snapshots/{snapshot_id}.json", *(f"objects/{d[:2]}/{d}" for d in objects)}

    def prune(self, keep):
        retained = set().union(*(self.references(item) for item in keep)) if keep else set()
        removed = 0
        for folder in ("snapshots", "objects"):
            for path in (self.root / folder).rglob("*"):
                if path.is_file() and path.relative_to(self.root).as_posix() not in retained:
                    removed += path.stat().st_size
                    path.unlink()
        return removed

    def pack(self, snapshot_id, target):
        root = f"snapshots/{snapshot_id}.json"
        others = sorted(self.references(snapshot_id) - {root}, reverse=True)
        with tarfile.open(target, "x") as archive:
            for name in [root, *others]:
                info = archive.gettarinfo(self.root / name, name)
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                info.mtime, info.mode = 0, 0o644
                with (self.root / name).open("rb") as stream:
                    archive.addfile(info, stream)

    def unpack(self, source, max_bytes=2**40, max_member_bytes=2**29):
        try:
            return self._unpack(source, max_bytes, max_member_bytes)
        except (tarfile.TarError, EOFError) as error:
            raise ArchiveError(f"damaged archive file: {error}") from error

    def _unpack(self, source, max_bytes, max_member_bytes):
        total, root = 0, None
        with tarfile.open(source, "r:") as archive:
            for member in archive:
                if not member.isfile() or not MEMBER.fullmatch(member.name):
                    raise ArchiveError(f"unexpected archive member: {member.name}")
                if root is None:
                    if not member.name.startswith("snapshots/"):
                        raise ArchiveError("the first archive member must be the root manifest")
                    root = Path(member.name).stem
                total += member.size
                if total > max_bytes or member.size > max_member_bytes:
                    raise ArchiveError("archive exceeds the size limit")
                stream = archive.extractfile(member)
                blocks = iter(lambda: stream.read(BLOCK), b"")
                self._publish(self.root / member.name, blocks, Path(member.name).stem)
        if root is None:
            raise ArchiveError("empty archive")
        return root
