import argparse
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import torch
from huggingface_hub import hf_hub_download
from transformers import AutoModel, AutoTokenizer

MODEL = "BAAI/bge-base-en-v1.5"

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=12000)
parser.add_argument("--output", type=Path, default=Path("benchmarks/data"))
arguments = parser.parse_args()

texts, seen = [], set()
source = hf_hub_download(
    "Mohammadta/BEAM", "data/1M-00000-of-00001.parquet", repo_type="dataset", local_files_only=True
)
for batch in pq.ParquetFile(source).iter_batches(batch_size=1, columns=["chat"]):
    for conversation in batch.to_pylist():
        for session in conversation["chat"] or []:
            for turn in session or []:
                text = (turn.get("content") or "").strip()
                if len(text) >= 40 and text not in seen:
                    seen.add(text)
                    texts.append(text)
    if len(texts) >= arguments.rows:
        break
texts = texts[: arguments.rows]

device = "mps" if torch.backends.mps.is_available() else "cpu"
tokenizer = AutoTokenizer.from_pretrained(MODEL, local_files_only=True)
model = AutoModel.from_pretrained(MODEL, local_files_only=True).to(device).eval()
order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
vectors = np.empty((len(texts), model.config.hidden_size), dtype="<f4")
with torch.inference_mode():
    for start in range(0, len(order), 64):
        chosen = order[start : start + 64]
        tokens = tokenizer(
            [texts[i] for i in chosen],
            padding=True,
            truncation=True,
            max_length=256,
            return_tensors="pt",
        ).to(device)
        output = model(**tokens).last_hidden_state[:, 0]
        output = torch.nn.functional.normalize(output, dim=1)
        vectors[chosen] = output.float().cpu().numpy()

arguments.output.mkdir(parents=True, exist_ok=True)
np.save(arguments.output / "vectors.npy", vectors)
pq.write_table(pa.table({"text": texts}), arguments.output / "texts.parquet")
print(len(texts), vectors.shape, sum(map(len, texts)))
