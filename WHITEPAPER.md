# A complete, portable archive for AI memory

Lumen Labs, draft 0.1, 27 December 2026

## Summary

AI memory systems combine source text, a knowledge graph and embeddings, usually in separate databases. We describe an archive that holds all three as backend-neutral records in Parquet, with a hash for every record and with incremental snapshots. On 12,000 real texts with real embeddings, 30 daily snapshots used 1.15 times the space of one full export. Generic chunk deduplication used 10.7 to 20.4 times.

The building blocks are not new, and we do not claim they are. The contribution is the combination: one archive that is complete, engine-neutral, exact, incremental and restorable per brain. We found no existing memory format that documents all five. Our search was not exhaustive.

## 1. The problem

A backup format for AI memory has to answer six questions.

| Question | Why it is hard here |
|---|---|
| Is everything there? | Text, graph and vectors live in different stores |
| Do the parts match? | Each store is read at a slightly different time |
| Can another engine read it? | Physical dumps tie data to one database and version |
| Is it exact? | Text formats and quantisation change floating-point values |
| What does a daily copy cost? | Embeddings are large and barely compress |
| Can I restore one brain? | Database dumps usually cover everything |

At 3,072 dimensions, one float32 embedding takes 12,288 bytes. That is often more than the passage it describes. Repeated full copies are mostly repeated embeddings.

## 2. What we chose, and why

### Logical records, not database dumps

A physical dump restores the same system without rebuilding indexes, and operators should keep one for that. It cannot move between engines or restore one brain. We export logical records and rebuild indexes on import.

### Parquet for everything

Parquet is not the best at everything. Zeng et al. tested it on 30 embedding datasets and found that no format they tested compressed embeddings well, and that columnar formats were weak at vector search [1]. The authors of Lance show that well-configured Parquet can have over 60 times better random access than its defaults [2].

A backup is read in full, so random access matters little. Long-term readability matters a lot, and Parquet has independent readers in many languages. It is also adding a dedicated type for fixed-size vectors [3], which a later version can adopt.

### Bit-exact embeddings

Embeddings compress poorly without loss. Recent work reports about 1.2 times for the best lossless methods [4], and its better result accepts a small error. We measured 0.86 times raw size, a 14% saving.

Loss would save much more. In our test, float16 changed the ten nearest neighbours of 5 queries in 1,000, and simple int8 changed 142. That may suit a sharing copy. A backup should return what was stored, so 0.1 allows only float32.

### Changes by record, not by byte

Backup tools split files into chunks and store each chunk once [5, 6]. Parquet compresses rows together, so a one-row edit changes a whole compressed page. Aligning pages to content helps, and helped in our test, but edits spread through the data still touch many pages.

A memory system already knows its record ids. We hash each record and store only those whose hash changed. Finding them means reading two small columns of the previous snapshot, not its vectors.

The cost is a longer list of segments and some obsolete rows, which periodic rewriting removes. In our test, the latest snapshot alone was 15% larger than a fresh export.

### One hash that any engine can reproduce

File hashes detect damage, but two correct exports of the same brain can have different files. A stream digest covers the logical records in id order, so it does not depend on the engine, segment layout or history. A restore can export the new brain and compare.

### Honest limits inside the file

The manifest states whether the data came from one database snapshot, from a brain with writes blocked, or from neither. It lists everything that was left out. We would rather have an archive admit a weakness than hide it.

## 3. Evidence

Data: 12,000 deduplicated turns from the BEAM dataset (26.4 MB of text), embedded with `BAAI/bge-base-en-v1.5` at 768 dimensions. Details are in the [benchmark notes](benchmarks/README.md).

| Embedding storage | Relative to raw | Exact |
|---|---:|---|
| JSON Lines | 3.10 | yes |
| JSON Lines + Zstandard | 1.25 | yes |
| Raw + Zstandard | 0.93 | yes |
| Parquet fixed-width binary, split | 0.86 | yes |
| **Parquet list, split (chosen)** | **0.86** | yes |
| float16 + Zstandard | 0.46 | no |
| int8 + Zstandard | 0.19 | no |

| 30 daily snapshots, 9,000 growing to 11,349 records | Stored | Relative to one full export |
|---|---:|---:|
| Full exports | 955 MB | 27.0 |
| FastCDC chunks over Parquet | 722 MB | 20.4 |
| FastCDC chunks over content-defined Parquet | 379 MB | 10.7 |
| **Brain Archive** | **41 MB** | **1.15** |

**What this supports.** On this data and at this change rate, record-level changes store far less than file-level deduplication, with no loss.

**What it does not show.**

- The change rate is ours: 1% added, 0.2% edited and 0.1% deleted each day. Graph systems that update counters or timestamps on many nodes will write more.
- The chunking baselines were not tuned. Smaller chunks would narrow the gap.
- The incremental test covers text and vectors. Graph records are covered by correctness tests on synthetic data, not by a size benchmark.
- 768 dimensions, one model, one dataset, one machine. We have not tested 3,072 dimensions or millions of records.
- No production engine reads or writes the format yet. Equal digests across engines follow from the design and are still to be shown.

## 4. Prior work

| Work | What it does | Difference |
|---|---|---|
| [Portable AI Memory 1.0](https://portable-ai-memory.org/spec/v1.0/) | JSON interchange with optional embeddings, incremental exports and signatures | Aimed at exchanging memories. JSON is costly for vectors, and its checksum covers the memories array |
| [Memory Interchange Format 2.0](https://github.com/varun29ankuS/mif-spec) (draft) | JSON with optional graph and vectors | Aimed at exchange |
| [COGX](https://docs.cognee.ai/core-concepts/further-concepts/cogx) | JSON Lines graph archive from Cognee | States that it is not a full backup, and leaves embeddings out |
| Portable Agent Memory [7] | Signed, content-addressed memory transfer between agents | Focus on provenance and transfer. We share the hash-linked design |
| [Vector Dataset Format](https://github.com/AI-Northstar-Tech/vector-io) | Parquet and JSON metadata for moving vector databases | Vectors only |
| GraphAr [8] | Graphs in columnar files for data lakes | Optimised for graph queries, with no memory text or backup history |
| Property Graph Exchange Format [9] | Text and JSON for property graphs | Graph only |
| [BagIt](https://www.rfc-editor.org/rfc/rfc8493), RO-Crate [10] | Packaging with checksums and metadata | General packaging. An archive can be placed inside either |

Content-addressed snapshots and "latest write wins" segments are long-established in version control, backup tools and table formats.

If you only need to move a few memories between assistants, use one of the interchange formats. This one is for keeping and restoring all of it.

## 5. Privacy and safety

**Embeddings are personal data if the text is.** Morris et al. recovered 92% of 32-token inputs exactly from their embeddings [11], and a later study reproduced the main result [12]. An archive without text is not anonymous.

**Do not share storage between customers.** Deduplicated stores can leak information through chunk frequency even when encrypted [13]. Repositories belong to one customer.

**Deletion takes two steps.** Incremental archives keep old rows until a rewrite. The specification says so and requires both a rewrite and removal of old snapshots. Services should keep retention bounded, and should reapply later deletions after restoring an older snapshot.

**An imported memory can carry instructions.** Text that later reaches a language model can try to steer it. Importers must treat it as data, and hashes do not make it trustworthy.

## 6. What would change our mind

- If graph updates touch most nodes daily, record-level snapshots lose their advantage. Volatile counters would need to be separated from stable content.
- If restoring is slower than re-reading the original sources, the vectors are not worth storing.
- If two engines cannot produce the same digest for the same brain, the record model is wrong.
- If an existing open format adds exact vectors, graph and incremental history, we should join it instead of competing.

## 7. Next steps

1. Export and import from BrainAPI's two storage profiles, and compare digests across them.
2. Measure a real graph over several weeks, and 3,072-dimension vectors at one million records.
3. An independent reader in another language, built only from the specification.
4. Signatures, and an optional reduced-precision sharing copy.

## References

Titles, authors and identifiers were checked against Crossref or arXiv on 27 December 2026. arXiv items without a DOI are preprints and may not be peer reviewed.

1. X. Zeng et al. *An Empirical Evaluation of Columnar Storage Formats.* PVLDB 17(2):148–161, 2023. [doi:10.14778/3626292.3626298](https://doi.org/10.14778/3626292.3626298)
2. W. Pace et al. *Lance: Efficient Random Access in Columnar Storage through Adaptive Structural Encodings.* 2025. [arXiv:2504.15247](https://arxiv.org/abs/2504.15247). Written by the format's authors.
3. Opteryx. *Parquet finite vector.* 6 December 2026. [Article](https://docs.opteryx.app/blog/2026-12-06-parquet-finite-vector). A secondary source.
4. H. Xiao. *Embedding Compression via Spherical Coordinates.* 2026. [arXiv:2602.00079](https://arxiv.org/abs/2602.00079)
5. M. Gregoriadis et al. *A Thorough Investigation of Content-Defined Chunking Algorithms for Data Deduplication.* 2024. [arXiv:2409.06066](https://arxiv.org/abs/2409.06066)
6. M. Gregoriadis et al. *Benchmarking Content-Defined Chunking Algorithms for Data Deduplication.* 2026. [arXiv:2610.13704](https://arxiv.org/abs/2610.13704)
7. S. K. Ravindran. *Portable Agent Memory: A Protocol for Cryptographically-Verified Memory Transfer Across Heterogeneous AI Agents.* 2026. [arXiv:2605.11032](https://arxiv.org/abs/2605.11032)
8. X. Li et al. *GraphAr: An Efficient Storage Scheme for Graph Data in Data Lakes.* PVLDB 18(3):530–543, 2024. [doi:10.14778/3712221.3712223](https://doi.org/10.14778/3712221.3712223)
9. H. Chiba, R. Yamanaka, S. Matsumoto. *Property Graph Exchange Format.* 2019. [arXiv:1907.03936](https://arxiv.org/abs/1907.03936)
10. S. Soiland-Reyes et al. *Packaging research artefacts with RO-Crate.* Data Science 5(2):97–138, 2022. [doi:10.3233/ds-210053](https://doi.org/10.3233/ds-210053)
11. J. X. Morris et al. *Text Embeddings Reveal (Almost) As Much As Text.* 2023. [arXiv:2310.06816](https://arxiv.org/abs/2310.06816)
12. D. Seputis et al. *Rethinking the Privacy of Text Embeddings: A Reproducibility Study.* 2025. [arXiv:2507.07700](https://arxiv.org/abs/2507.07700)
13. J. Li et al. *Information Leakage in Encrypted Deduplication via Frequency Analysis: Attacks and Defenses.* 2019. [arXiv:1904.05736](https://arxiv.org/abs/1904.05736)
