# Benchmark

Raw output: [results.json](results.json).

## Data

- Text: the first 12,000 distinct turns of at least 40 characters in the 1M split of [BEAM](https://huggingface.co/datasets/Mohammadta/BEAM) (CC BY-SA 4.0). The text is not included in this repository.
- Embeddings: [`BAAI/bge-base-en-v1.5`](https://huggingface.co/BAAI/bge-base-en-v1.5), 768 dimensions, first token, normalised, inputs cut at 256 tokens. These are real model outputs.

## Method

**Encodings.** Each encoding stores the same 36.9 MB matrix. Times are medians of five runs in memory. Exactness compares every byte after reading back. The JSON baseline writes the shortest decimal that preserves float32.

**Lossy variants.** 1,000 random queries against all vectors with exact inner product. We count queries whose ten nearest neighbours changed as a set.

**Snapshots.** 9,000 records, then 29 days. Each day adds 90 new records, edits 18 and deletes 9, all picked at random. An edit changes the text and replaces the vector. All 30 snapshots are kept. The baselines are:

- a full Parquet export every day;
- FastCDC over those files, with 16, 64 and 256 KiB minimum, average and maximum chunks;
- the same, with Parquet's content-defined pages turned on.

Baseline sizes leave out their indexes. Brain Archive sizes include manifests and record digests.

## Limits

The change rate is an assumption and was not measured from users. The baselines are not tuned. The snapshot test has no graph records. It ran on one Apple silicon laptop with other programs open, so treat times as rough. Sizes for a given input are repeatable.

## Run it

`prepare.py` needs `torch`, `transformers` and `huggingface_hub`, and expects the dataset and the model in the local Hugging Face cache.

```bash
pip install -e '.[benchmark]'
python benchmarks/prepare.py
python benchmarks/run.py
```
