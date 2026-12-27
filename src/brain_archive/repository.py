import json
import os
import re
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import jsonschema

from .canonical import canonical_bytes, sha256_hex
from .segments import (
    ArchiveError,
    normalize,
    read_index,
    read_segment,
    read_tombstones,
    record_digest,
    stream_digest,
    to_record,
    write_segment,
    write_tombstones,
)

FORMAT = "brain-archive"
VERSION = "0.1"
MEMBER = re.compile(r"(objects/[0-9a-f]{2}/[0-9a-f]{64}|snapshots/[0-9a-f]{64}\.json)")
SCHEMA = json.loads((Path(__file__).parent / "manifest.schema.json").read_text())


class Repository:
    def __init__(self, root):
        self.root = Path(root)

    def _object_path(self, digest):
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ArchiveError("invalid object digest")
        return self.root / "objects" / digest[:2] / digest

    def _publish(self, path, data):
        if path.exists():
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=path.parent)
        with os.fdopen(handle, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)

    def put_object(self, data):
        digest = sha256_hex(data)
        self._publish(self._object_path(digest), data)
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
        jsonschema.validate(manifest, SCHEMA)
        if manifest["kind"] == "brain":
            self._check_streams(manifest)
        return manifest

    def _check_streams(self, manifest):
        names = [stream["name"] for stream in manifest["streams"]]
        spaces = [space["stream"] for space in manifest["spaces"]]
        vectors = [s["name"] for s in manifest["streams"] if s["kind"] == "vectors"]
        if len(set(names)) != len(names):
            raise ArchiveError("stream names must be unique")
        if sorted(spaces) != sorted(vectors):
            raise ArchiveError("each vector stream needs exactly one space")

    def _commit(self, manifest):
        jsonschema.validate(manifest, SCHEMA)
        if manifest["kind"] == "brain":
            self._check_streams(manifest)
        data = canonical_bytes(manifest)
        snapshot_id = sha256_hex(data)
        self._publish(self.root / "snapshots" / f"{snapshot_id}.json", data)
        return snapshot_id

    def _winners(self, segments):
        winners, digests = {}, {}
        for position, segment in enumerate(segments):
            data = self.get_object(segment["object"])
            if segment["op"] == "delete":
                for key in read_tombstones(data):
                    winners.pop(key, None)
                    digests.pop(key, None)
                continue
            for key, digest in read_index(data).items():
                winners[key] = position
                digests[key] = digest
        return winners, digests

    def _segment(self, op, data, rows):
        return {"op": op, "object": self.put_object(data), "bytes": len(data), "rows": rows}

    def _write_rows(self, kind, rows, segment_rows):
        segments, buffer = [], []
        for row in rows:
            buffer.append(row)
            if len(buffer) >= segment_rows:
                segments.append(self._segment("put", write_segment(kind, buffer), len(buffer)))
                buffer = []
        if buffer:
            segments.append(self._segment("put", write_segment(kind, buffer), len(buffer)))
        return segments

    def _write_stream(self, name, kind, source, previous, segment_rows, max_delta, max_segments):
        base = previous["segments"] if previous else []
        _, known = self._winners(base)
        live = {}

        def changed():
            for record in source():
                row = normalize(kind, record)
                if row["id"] in live:
                    raise ArchiveError(f"duplicate id in {name}: {row['id']}")
                live[row["id"]] = row["digest"]
                if known.get(row["id"]) != row["digest"]:
                    yield row

        segments = [*base, *self._write_rows(kind, changed(), segment_rows)]
        if removed := [key for key in known if key not in live]:
            segments.append(self._segment("delete", write_tombstones(removed), len(removed)))
        stored = sum(segment["rows"] for segment in segments)
        if base and (stored > len(live) * (1 + max_delta) or len(segments) > max_segments):
            merged = self._merged(kind, segments)
            segments = self._write_rows(kind, merged, segment_rows)
        return {
            "name": name,
            "kind": kind,
            "count": len(live),
            "digest": stream_digest(live),
            "segments": segments,
        }

    def _merged(self, kind, segments):
        winners, _ = self._winners(segments)
        for position, segment in enumerate(segments):
            if segment["op"] == "delete":
                continue
            for row in read_segment(kind, self.get_object(segment["object"])):
                if winners.get(row["id"]) == position:
                    yield row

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
            written.append(
                self._write_stream(
                    name, kind, rows, base, segment_rows, max_delta, max_segments
                )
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
                "consistency": consistency,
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

    def _stream(self, manifest, name):
        for stream in manifest["streams"]:
            if stream["name"] == name:
                return stream
        raise ArchiveError(f"unknown stream {name}")

    def read(self, snapshot_id, name):
        stream = self._stream(self.manifest(snapshot_id), name)
        for row in self._merged(stream["kind"], stream["segments"]):
            yield to_record(stream["kind"], row)

    def verify(self, snapshot_id):
        manifest = self.manifest(snapshot_id)
        if manifest["kind"] == "set":
            return {
                "kind": "set",
                "members": {m["name"]: self.verify(m["snapshot"]) for m in manifest["members"]},
            }
        spaces = {space["stream"]: space for space in manifest["spaces"]}
        identities, endpoints, report = {}, [], {}
        for stream in manifest["streams"]:
            name, kind, live = stream["name"], stream["kind"], {}
            for row in self._merged(kind, stream["segments"]):
                if record_digest(kind, row) != row["digest"]:
                    raise ArchiveError(f"record digest mismatch in {name}: {row['id']}")
                if kind == "vectors" and len(row["embedding"]) != spaces[name]["dimensions"]:
                    raise ArchiveError(f"wrong vector dimension in {name}: {row['id']}")
                if kind == "edges":
                    endpoints.append((row["source"], row["target"]))
                live[row["id"]] = row["digest"]
            if len(live) != stream["count"] or stream_digest(live) != stream["digest"]:
                raise ArchiveError(f"stream digest mismatch: {name}")
            identities[name] = set(live)
            report[name] = {"count": len(live), "digest": stream["digest"]}
        nodes = identities.get("nodes", set())
        orphans = {
            name: len(identities[name] - identities.get(space["owner"], set()))
            for name, space in spaces.items()
            if name in identities
        }
        return {
            "kind": "brain",
            "streams": report,
            "dangling_edges": sum(a not in nodes or b not in nodes for a, b in endpoints),
            "orphan_vectors": orphans,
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

    def unpack(self, source, max_bytes=2**40):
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
                if total > max_bytes:
                    raise ArchiveError("archive exceeds the size limit")
                data = archive.extractfile(member).read()
                if sha256_hex(data) != Path(member.name).stem:
                    raise ArchiveError(f"corrupt archive member: {member.name}")
                self._publish(self.root / member.name, data)
        if root is None:
            raise ArchiveError("empty archive")
        return root
