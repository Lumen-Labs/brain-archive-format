import io
import json
import random
import tarfile
from datetime import datetime, timezone

import jsonschema
import numpy as np
import pytest

from brain_archive import ArchiveError, Repository
from brain_archive.__main__ import main
from brain_archive.canonical import canonical_bytes, decode_value, encode_value
from brain_archive.segments import read_tombstones

SOURCE = {"system": "test", "version": "1"}
CONSISTENCY = {
    "level": "snapshot",
    "started_at": "2026-12-27T00:00:00Z",
    "finished_at": "2026-12-27T00:00:01Z",
}
SPACE = {
    "stream": "vectors.nodes",
    "owner": "nodes",
    "model": "test-model",
    "dimensions": 8,
    "metric": "cosine",
    "dtype": "float32",
}


def make_brain(size=50, seed=1):
    rng = np.random.default_rng(seed)
    nodes = {
        f"n{i}": {
            "id": f"n{i}",
            "name": f"Node {i} è 漢字",
            "labels": ["PERSON", "EVENT"],
            "props": {"score": 1.0, "rank": i, "seen": datetime(2026, 1, 1, tzinfo=timezone.utc)},
        }
        for i in range(size)
    }
    edges = {
        f"e{i}": {
            "id": f"e{i}",
            "type": "KNOWS",
            "source": f"n{i}",
            "target": f"n{(i + 1) % size}",
            "props": {"nested": {"weight": 0.25}, "none": None},
        }
        for i in range(size)
    }
    vectors = {
        f"n{i}": {"id": f"n{i}", "owner": f"n{i}", "embedding": rng.normal(size=8).astype("<f4"), "props": {}}
        for i in range(size)
    }
    return {"nodes": nodes, "edges": edges, "vectors.nodes": vectors}


def as_streams(brain):
    kinds = {"nodes": "nodes", "edges": "edges", "vectors.nodes": "vectors"}
    return {n: (kinds[n], lambda rows=rows: iter(rows.values())) for n, rows in brain.items()}


def write(repository, brain, **options):
    return repository.write_brain(
        as_streams(brain),
        source=SOURCE,
        brain={"name": "demo"},
        consistency=CONSISTENCY,
        spaces=[SPACE],
        excluded=[{"name": "pat", "reason": "secret"}],
        **options,
    )


def load(repository, snapshot, name):
    return {record["id"]: record for record in repository.read(snapshot, name)}


def assert_same(repository, snapshot, brain):
    for name, expected in brain.items():
        actual = load(repository, snapshot, name)
        assert actual.keys() == expected.keys()
        for key, record in expected.items():
            if name == "vectors.nodes":
                assert actual[key]["embedding"].tobytes() == record["embedding"].tobytes()
                continue
            wanted = dict(record)
            if "labels" in wanted:
                wanted["labels"] = sorted(wanted["labels"])
            assert actual[key] == wanted


def digests(repository, snapshot):
    return {s["name"]: s["digest"] for s in repository.manifest(snapshot)["streams"]}


def test_values_round_trip_without_losing_type():
    values = {
        "int": 1,
        "float": 1.0,
        "big": 2**80,
        "infinite": float("inf"),
        "bytes": b"\x00\xff",
        "when": datetime(2026, 1, 2, 3, 4, 5, 6),
        "reserved": {"$type": "mine", "value": 3},
        "list": [None, True, "x", 0.1],
    }
    encoded = json.loads(canonical_bytes(encode_value(values)))
    decoded = decode_value(encoded)
    assert decoded == values
    assert isinstance(decoded["float"], float) and isinstance(decoded["int"], int)


def test_full_round_trip_is_exact(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    snapshot = write(repository, brain)
    assert_same(repository, snapshot, brain)
    report = repository.verify(snapshot)
    assert report["dangling_edges"] == 0
    assert report["orphan_vectors"] == {"vectors.nodes": 0}


def test_digest_ignores_order_and_segmentation(tmp_path):
    brain = make_brain()
    shuffled = {}
    for name, rows in brain.items():
        items = list(rows.items())
        random.Random(3).shuffle(items)
        shuffled[name] = dict(items)
    first, second = Repository(tmp_path / "a"), Repository(tmp_path / "b")
    left = write(first, brain, segment_rows=7)
    right = write(second, shuffled, segment_rows=1000)
    assert digests(first, left) == digests(second, right)


def test_incremental_snapshots_match_full_exports(tmp_path):
    repository, brain, rng = Repository(tmp_path / "chain"), make_brain(), random.Random(9)
    parent = write(repository, brain)
    for step in range(12):
        for name in brain:
            keys = list(brain[name])
            del brain[name][rng.choice(keys)]
            changed = rng.choice(list(brain[name]))
            brain[name][changed] = {**brain[name][changed], "props": {"step": step}}
        fresh = make_brain(3, seed=100 + step)
        for name, rows in fresh.items():
            for key, row in rows.items():
                identity = f"{key}-{step}"
                brain[name][identity] = {**row, "id": identity}
                if name == "vectors.nodes":
                    brain[name][identity]["owner"] = identity
        parent = write(repository, brain, parent=parent, max_segments=9)
        assert_same(repository, parent, brain)
        independent = Repository(tmp_path / f"full-{step}")
        assert digests(repository, parent) == digests(independent, write(independent, brain))
        repository.verify(parent)


def test_unchanged_brain_adds_no_objects(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    first = write(repository, brain)
    before = {p for p in (tmp_path / "objects").rglob("*") if p.is_file()}
    second = write(repository, brain, parent=first)
    assert {p for p in (tmp_path / "objects").rglob("*") if p.is_file()} == before
    assert digests(repository, first) == digests(repository, second)


def test_reinserted_record_survives_its_tombstone(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    original = brain["nodes"]["n1"]
    first = write(repository, brain, max_delta=10)
    del brain["nodes"]["n1"]
    second = write(repository, brain, parent=first, max_delta=10)
    assert "n1" not in load(repository, second, "nodes")
    assert repository.verify(second)["dangling_edges"] == 2
    brain["nodes"]["n1"] = original
    third = write(repository, brain, parent=second, max_delta=10)
    assert "n1" in load(repository, third, "nodes")
    repository.verify(third)


def test_pack_is_deterministic_and_restores_a_set(tmp_path):
    repository = Repository(tmp_path / "source")
    one, two = make_brain(seed=1), make_brain(20, seed=2)
    members = [
        {"name": "one", "snapshot": write(repository, one)},
        {"name": "two", "snapshot": write(repository, two)},
    ]
    whole = repository.write_set(members, source=SOURCE)
    repository.pack(whole, tmp_path / "a.brain")
    repository.pack(whole, tmp_path / "b.brain")
    assert (tmp_path / "a.brain").read_bytes() == (tmp_path / "b.brain").read_bytes()
    target = Repository(tmp_path / "target")
    target.unpack(tmp_path / "a.brain")
    assert target.verify(whole)["members"].keys() == {"one", "two"}
    assert_same(target, members[1]["snapshot"], two)


def test_prune_keeps_only_retained_snapshots(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    first = write(repository, brain)
    brain["nodes"]["n1"]["props"] = {"changed": True}
    second = write(repository, brain, parent=first, max_delta=0)
    assert repository.prune([second]) > 0
    assert repository.snapshots() == [second]
    assert_same(repository, second, brain)


def stored_ids(folder):
    objects = (p for p in (folder / "objects").rglob("*") if p.is_file())
    return {key for path in objects for key in read_tombstones(path.read_bytes())}


def test_erasure_needs_compaction_and_pruning(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    first = write(repository, brain)
    for name, key in (("nodes", "n1"), ("vectors.nodes", "n1"), ("edges", "e0"), ("edges", "e1")):
        del brain[name][key]
    second = write(repository, brain, parent=first)
    repository.prune([second])
    assert "n1" in stored_ids(tmp_path)
    third = write(repository, brain, parent=second, max_delta=0)
    repository.prune([third])
    assert not {"n1", "e0", "e1"} & stored_ids(tmp_path)
    assert_same(repository, third, brain)


def test_packed_archive_identifies_its_root(tmp_path, monkeypatch, capsys):
    repository, brain = Repository(tmp_path / "source"), make_brain()
    snapshot = write(repository, brain)
    repository.pack(snapshot, tmp_path / "one.brain")
    assert Repository(tmp_path / "target").unpack(tmp_path / "one.brain") == snapshot
    for command in ("inspect", "verify"):
        monkeypatch.setattr("sys.argv", ["brain-archive", command, str(tmp_path / "one.brain")])
        assert main() == 0
        assert json.loads(capsys.readouterr().out)["snapshot"] == snapshot
    (tmp_path / "broken.brain").write_bytes(b"not an archive")
    monkeypatch.setattr("sys.argv", ["brain-archive", "verify", str(tmp_path / "broken.brain")])
    assert main() == 1


def test_vectors_without_an_owner_are_allowed_and_missing_owners_are_reported(tmp_path):
    repository, brain = Repository(tmp_path), make_brain(4)
    brain["vectors.nodes"]["n1"]["owner"] = ""
    brain["vectors.nodes"]["n2"]["owner"] = "gone"
    report = repository.verify(write(repository, brain))
    assert report["orphan_vectors"] == {"vectors.nodes": 1}


def test_large_segments_are_split_by_size_and_index_files_are_removed(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    snapshot = write(repository, brain, segment_bytes=1000)
    streams = {s["name"]: s for s in repository.manifest(snapshot)["streams"]}
    assert len(streams["vectors.nodes"]["segments"]) > 1
    assert_same(repository, snapshot, brain)
    assert not list(tmp_path.glob(".index-*"))


def test_live_records_can_be_compared_without_writing_an_archive(tmp_path):
    repository, brain = Repository(tmp_path), make_brain()
    report = repository.verify(write(repository, brain))["streams"]
    for name, (kind, rows) in as_streams(brain).items():
        assert repository.digest(kind, reversed(list(rows()))) == report[name]


def test_unpack_enforces_size_limits(tmp_path):
    repository = Repository(tmp_path / "source")
    snapshot = write(repository, make_brain())
    repository.pack(snapshot, tmp_path / "one.brain")
    for limit in ("max_bytes", "max_member_bytes"):
        with pytest.raises(ArchiveError, match="size limit"):
            Repository(tmp_path / limit).unpack(tmp_path / "one.brain", **{limit: 100})


def test_a_truncated_file_is_reported_as_damaged(tmp_path):
    repository = Repository(tmp_path / "source")
    repository.pack(write(repository, make_brain()), tmp_path / "one.brain")
    content = (tmp_path / "one.brain").read_bytes()
    (tmp_path / "cut.brain").write_bytes(content[: len(content) // 2])
    with pytest.raises(ArchiveError, match="damaged"):
        Repository(tmp_path / "target").unpack(tmp_path / "cut.brain")


def test_corruption_is_detected(tmp_path):
    repository = Repository(tmp_path)
    snapshot = write(repository, make_brain())
    victim = next(p for p in (tmp_path / "objects").rglob("*") if p.is_file())
    data = bytearray(victim.read_bytes())
    data[len(data) // 2] ^= 1
    victim.write_bytes(data)
    with pytest.raises(ArchiveError, match="corrupt object"):
        repository.verify(snapshot)


def test_manifest_tampering_and_missing_objects_are_detected(tmp_path):
    repository = Repository(tmp_path)
    snapshot = write(repository, make_brain())
    next(p for p in (tmp_path / "objects").rglob("*") if p.is_file()).unlink()
    with pytest.raises(ArchiveError, match="missing object"):
        repository.verify(snapshot)
    path = tmp_path / "snapshots" / f"{snapshot}.json"
    path.write_bytes(path.read_bytes().replace(b"demo", b"evil"))
    with pytest.raises(ArchiveError, match="corrupt manifest"):
        repository.manifest(snapshot)


@pytest.mark.parametrize("name", ["../escape", "/etc/passwd", "objects/zz/readme"])
def test_unpack_rejects_unexpected_members(tmp_path, name):
    target = tmp_path / "bad.brain"
    with tarfile.open(target, "w") as archive:
        info = tarfile.TarInfo(name)
        info.size = 1
        archive.addfile(info, io.BytesIO(b"x"))
    with pytest.raises(ArchiveError, match="unexpected archive member"):
        Repository(tmp_path / "out").unpack(target)


def test_secrets_duplicates_and_bad_vectors_are_rejected(tmp_path):
    repository, brain = Repository(tmp_path), make_brain(3)
    with pytest.raises(jsonschema.ValidationError):
        repository.write_brain(
            {}, source=SOURCE, brain={"name": "x", "pat": "s"}, consistency=CONSISTENCY
        )
    duplicate = {"nodes": ("nodes", lambda: iter([brain["nodes"]["n1"]] * 2))}
    with pytest.raises(ArchiveError, match="duplicate id"):
        repository.write_brain(
            duplicate, source=SOURCE, brain={"name": "x"}, consistency=CONSISTENCY
        )
    undescribed = {"vectors.nodes": ("vectors", lambda: iter(brain["vectors.nodes"].values()))}
    with pytest.raises(ArchiveError, match="exactly one space"):
        repository.write_brain(
            undescribed, source=SOURCE, brain={"name": "x"}, consistency=CONSISTENCY
        )
    brain["vectors.nodes"]["n1"]["embedding"] = [float("nan")] * 8
    with pytest.raises(ArchiveError, match="finite"):
        write(repository, brain)
