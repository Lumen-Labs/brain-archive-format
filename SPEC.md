# Brain Archive Format, version 0.2 (draft)

The key words MUST, MUST NOT, SHOULD and MAY are to be interpreted as described in [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119) and [RFC 8174](https://www.rfc-editor.org/rfc/rfc8174).

## 1. Terms

- **Brain**: one isolated AI memory.
- **Record**: one logical item, such as a node or a passage.
- **Stream**: a named collection of records of one kind.
- **Segment**: an immutable Parquet file that adds or deletes records of one stream.
- **Snapshot**: a manifest describing one brain at one point in time.
- **Set**: a manifest that groups brain snapshots, normally a whole deployment.
- **Repository**: a store of segments and manifests.

## 2. Layout

```
objects/<first two hex digits>/<sha256>
snapshots/<sha256>.json
```

Names are the lowercase hexadecimal SHA-256 of the file's bytes. Files are immutable. The layout is the same in a directory, under an object storage prefix and in a packed archive.

A writer MUST store every object a manifest references before it publishes that manifest. An interrupted write therefore leaves unreferenced objects, never a broken snapshot.

## 3. Records

Every record has:

| Column | Parquet type | Meaning |
|---|---|---|
| `id` | string | Non-empty, unique within its stream |
| kind-specific columns | see below | Fields common to every engine |
| `props` | string | Canonical JSON object with everything else |
| `digest` | binary(32) | Record digest, section 5 |

| Kind | Columns between `id` and `props`, in order |
|---|---|
| `chunks` | `text` |
| `observations` | `text` |
| `documents` | none |
| `changes` | none |
| `nodes` | `name`, `labels` (list of string) |
| `edges` | `type`, `source`, `target` |
| `vectors` | `owner`, `embedding` (list of float32) |

- No column may contain null. Segments MUST contain exactly these columns, in this order.
- `source` and `target` are ids in the stream named `nodes`.
- `labels` is a set. It MUST be deduplicated and sorted by Unicode code point.
- A vector record's `id` is its own id. `owner` is the id of the record it represents, in the owner stream named by its space (section 6). `owner` is the empty string when the vector represents no single record, or when the source does not say which one.
- `embedding` MUST be finite. Writers MUST store the source's float32 values unchanged.
- Identifiers that only mean something inside one database, such as an internal vector row number, MUST NOT be used as `id`. They SHOULD be omitted and recreated on import.
- Values that have no kind-specific column MUST go in `props`, or be declared in `excluded`. A writer MUST NOT drop them silently.

## 4. Canonical values

`props` and manifests are serialised with [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785) (JSON Canonicalization Scheme). JSON cannot carry every value a database holds, so these are written as `{"$type": <name>, "value": <value>}`:

| Source value | `$type` | `value` |
|---|---|---|
| Integer beyond ±(2^53 − 1) | `integer` | Decimal string |
| Float with an integral value, such as `1.0` | `float` | Decimal string |
| NaN and infinities | `float` | `NaN`, `Infinity`, `-Infinity` |
| Date and time | `datetime` | ISO 8601, with offset if known |
| Date | `date` | ISO 8601 |
| Bytes | `bytes` | Base64 with padding |
| Object that itself has a `$type` key | `object` | The encoded object |

Tags apply inside `props`. Manifest fields hold plain JSON only.

## 5. Digests

`||` is concatenation, `NUL` is one zero byte, `JCS` is RFC 8785 serialisation and strings are UTF-8.

```
record = SHA-256( "brain-archive/record/1" || NUL || kind || NUL
                  || JCS([id, typed columns except embedding, in order])
                  || NUL || props
                  || NUL || embedding as little-endian float32 )

stream = SHA-256( "brain-archive/stream/1" || NUL
                  || record digests ordered by the UTF-8 bytes of id )
```

The last line of `record` is present only for `vectors`. A stream digest does not depend on read order, segment boundaries, compression or snapshot history. Two engines holding the same logical records produce the same digest.

## 6. Manifests

A manifest MUST validate against the [JSON Schema](src/brain_archive/manifest.schema.json). Readers MUST reject an unknown `format` or `version`, and SHOULD ignore unknown fields.

A brain manifest contains:

- `source`: the system and version that wrote it.
- `parent`: the snapshot it was derived from, or null. This is history only. A reader never needs the parent.
- `brain`: name and portable settings. It MUST NOT contain credentials at any depth.
- `streams`: for each stream, its kind, live record count, digest and ordered segments. Names are unique.
- `spaces`: for each vector stream, exactly one entry with the owner stream (or null), model, dimensions, metric and data type.
- `excluded`: what was left out, and why: `derived`, `secret`, `operational`, `backend-local` or `unsupported`. Each entry MAY have a `count`.
- `consistency`: the level and the time range of the read.

| Level | Promise |
|---|---|
| `snapshot` | All streams were read from one database snapshot |
| `fenced` | Writes to the brain were blocked while the streams were read |
| `fuzzy` | Writes may have happened during the read |

A writer MUST NOT claim a stronger level than it enforced.

A set manifest lists `members`, each with a name and a brain snapshot id. Members can be taken at different times. Each member's own `consistency` describes when.

## 7. Segments and incremental snapshots

Segments apply in order. A `put` segment inserts or replaces records by id. A `delete` segment has one column, `id`, and removes those records from everything before it. The last operation on an id wins.

A writer making an incremental snapshot:

1. reads only `id` and `digest` from the previous snapshot's segments;
2. scans the live brain and writes records whose digest is new or different;
3. writes a `delete` segment for ids that no longer exist;
4. publishes a manifest with the previous segments followed by the new ones.

Writers SHOULD rewrite a stream into fresh segments when stored rows exceed live rows by a chosen share (the reference uses 30%) or when it has too many segments (the reference uses 64). Rewriting does not change the stream digest.

Readers hold a whole segment in memory. Writers SHOULD start a new segment at about 64 MB of uncompressed data, and readers SHOULD refuse segments above a stated limit.

Segments are Parquet with Zstandard compression. Embeddings SHOULD use `BYTE_STREAM_SPLIT`. Readers MUST accept any standard Parquet encoding.

## 8. Packed archives

A packed archive is an uncompressed tar file with the extension `.brain`. It contains the root manifest, any member manifests and every referenced object.

- The root manifest MUST be the first member. It identifies the snapshot.
- Members MUST be regular files with names from section 2.
- For reproducible output, writers SHOULD zero owner, group and time and use mode 0644.

## 9. Reading and importing

Archives are untrusted input. A reader MUST:

1. reject member names outside section 2, and enforce limits on total and individual size;
2. check the SHA-256 of every file before parsing it;
3. validate the manifest;
4. check each record digest, stream count and stream digest, and vector dimensions.

It SHOULD report edges whose endpoints are missing and vectors whose non-empty `owner` is missing. These are properties of the source data and are not corruption.

An importer SHOULD:

- write into a new brain and make it visible only after verification succeeds;
- issue new credentials;
- reuse embeddings only if its model, dimensions and metric match the space, and otherwise compute new ones from the text;
- rebuild every `derived` item, such as search indexes;
- treat all text as data, never as instructions to an AI model.

## 10. Deletion and retention

A deleted record stays in earlier segments until the stream is rewritten and the old objects are removed. To erase data a writer MUST rewrite every affected stream **and** remove every snapshot and object that still holds it.

An object MUST NOT be removed while a retained manifest references it. Removal MUST NOT run at the same time as a writer unless recent unreferenced objects are protected by a grace period.

## 11. Security

- Embeddings can reveal their source text. They need the same protection as text.
- The format does not encrypt. Stores and packed files MUST be protected by the storage layer or by an outer encryption tool.
- Hashes detect damage. They do not prove who wrote an archive. Readers that need that MUST get the snapshot id through a trusted channel, or sign it.
- Object names reveal when two files are equal. Repositories MUST NOT be shared between customers.

## 12. Known gaps in 0.2

No signatures, no built-in encryption, no quantised or sparse or multi-vector embeddings, no attachments, and no standard retention policy.

## 13. Changes from 0.1

- Vectors gained the `owner` column, and their `id` is now their own. In 0.1 it was the owner's id, which cannot represent a vector shared by several records or two vectors for one record.
- A space's `owner` can be null.
- `excluded` entries can carry a count.
- The reference implementation keeps its id index in a temporary SQLite file instead of in memory.
