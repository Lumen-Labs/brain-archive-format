# Brain Archive Format

**An open format for the whole of an AI memory: text, graph, metadata and embeddings, in one verifiable archive.**

Status: **v0.2 draft**. The reference implementation works and is tested. It is not yet connected to a production system, and the format may still change.

## Why

An AI memory is spread across a text store, a graph and a vector index. Copying each database gives you three files that only fit the same software, at the same version, at three slightly different moments. Exporting to JSON gives you something readable, but usually without the vectors, and at full size every time.

We think a memory belongs to the person who built it. That needs a file with these properties:

1. **Complete.** Text, nodes, relationships, metadata and exact embeddings travel together. Anything left out is listed with a reason.
2. **Independent.** It describes the memory, not the database. Any engine can read it.
3. **Verifiable.** Every record, stream and snapshot has a hash. A restore can prove that it matches.
4. **Incremental.** A daily backup stores what changed that day.
5. **Restorable alone.** One brain can be restored without touching the others, or a whole deployment at once.
6. **Honest.** The archive says how consistent it is. It never contains access keys.
7. **Boring underneath.** Parquet, Zstandard, JSON, SHA-256 and tar. If this project disappears, your data stays readable.

## How it works

```mermaid
flowchart LR
  S["set manifest<br/>whole deployment"] --> A["brain snapshot A"]
  S --> B["brain snapshot B"]
  A -. parent .-> P["previous snapshot of A"]
  A --> T["text segments"]
  A --> G["node and edge segments"]
  A --> V["vector segments"]
  P --> T
```

Data lives in immutable Parquet segments named by their SHA-256. A small JSON manifest lists the segments that make up a snapshot. A new snapshot reuses old segments and adds only changed rows and deletions. The same layout works as a folder, as an object storage prefix, or packed into one `.brain` file.

## Measured

12,000 real conversation turns and their real 768-dimension embeddings, on one laptop. [Method, full results and limits](benchmarks/README.md).

| 30 daily snapshots kept | Stored, relative to one full export |
|---|---:|
| Separate full exports | 27.0× |
| Generic chunk deduplication over Parquet | 20.4× |
| The same, with content-defined Parquet pages | 10.7× |
| **Brain Archive** | **1.16×** |

| Embeddings, bit-exact | Size relative to raw float32 |
|---|---:|
| JSON Lines | 3.10× |
| JSON Lines + Zstandard | 1.25× |
| **Parquet, byte-stream split + Zstandard** | **0.86×** |

The daily change rate (1% added, 0.2% edited, 0.1% deleted) is our assumption. A brain that rewrites more of itself will save less.

## Try it

```bash
pip install https://github.com/Lumen-Labs/brain-archive-format/archive/refs/tags/v0.2.0.tar.gz
```

To run the tests, clone the repository, then `pip install -e '.[dev]'` and `pytest`.

```python
from brain_archive import Repository

nodes = [{"id": "ada", "name": "Ada", "labels": ["PERSON"], "props": {"born": 1815}}]
vectors = [{"id": "v1", "owner": "ada", "embedding": [0.1, 0.2, 0.3], "props": {}}]

repository = Repository("backups")
snapshot = repository.write_brain(
    {
        "nodes": ("nodes", lambda: iter(nodes)),
        "vectors.nodes": ("vectors", lambda: iter(vectors)),
    },
    source={"system": "example", "version": "1.0"},
    brain={"name": "history"},
    consistency={
        "level": "snapshot",
        "started_at": "2026-12-27T00:00:00Z",
        "finished_at": "2026-12-27T00:00:01Z",
    },
    spaces=[{
        "stream": "vectors.nodes", "owner": "nodes", "model": "example",
        "dimensions": 3, "metric": "cosine", "dtype": "float32",
    }],
)
repository.verify(snapshot)
repository.pack(snapshot, "history.brain")
```

```bash
brain-archive verify history.brain
```

## Documents

- [Specification](SPEC.md): what a reader and a writer must do.
- [Whitepaper](WHITEPAPER.md): why the format looks like this, the evidence, prior work and open questions.
- [Benchmark](benchmarks/README.md): how to reproduce the numbers.

## License

[Apache-2.0](LICENSE). Made by Lumen Labs for [BrainAPI](https://brainapi.lumen-labs.ai), and meant to be useful without it.
