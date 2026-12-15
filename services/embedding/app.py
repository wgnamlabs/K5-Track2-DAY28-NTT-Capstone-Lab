"""OpenAI-compatible MiniLM embeddings for the Docker Desktop local profile."""

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated

import numpy as np
import onnxruntime as ort
from fastapi import FastAPI
from pydantic import BaseModel, Field
from tokenizers import Tokenizer


MODEL = Path("/models/paraphrase-multilingual-MiniLM-L12-v2")


@asynccontextmanager
async def lifespan(app):
    tokenizer = Tokenizer.from_file(str(MODEL / "tokenizer.json"))
    tokenizer.enable_truncation(max_length=128)
    tokenizer.enable_padding(pad_id=tokenizer.token_to_id("<pad>"), pad_token="<pad>")
    options = ort.SessionOptions()
    options.intra_op_num_threads = 3
    options.inter_op_num_threads = 1
    app.state.tokenizer = tokenizer
    app.state.model = ort.InferenceSession(
        str(MODEL / "model-quint8-avx2.onnx"), options, providers=["CPUExecutionProvider"],
    )
    yield


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None)


class Embeddings(BaseModel):
    input: Annotated[str, Field(min_length=1, max_length=16000)] | Annotated[list[str], Field(min_length=1, max_length=64)]
    model: str = "embed"


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/v1/embeddings")
def embeddings(body: Embeddings):
    texts = [body.input] if isinstance(body.input, str) else body.input
    encoded = app.state.tokenizer.encode_batch(texts)
    masks = np.array([item.attention_mask for item in encoded], dtype=np.int64)
    inputs = {
        "input_ids": np.array([item.ids for item in encoded], dtype=np.int64),
        "attention_mask": masks,
        "token_type_ids": np.array([item.type_ids for item in encoded], dtype=np.int64),
    }
    tokens = app.state.model.run(None, {item.name: inputs[item.name] for item in app.state.model.get_inputs()})[0]
    masked = masks[:, :, None].astype(np.float32)
    pooled = (tokens * masked).sum(axis=1) / masked.sum(axis=1).clip(min=1)
    vectors = pooled / np.linalg.norm(pooled, axis=1, keepdims=True).clip(min=1e-12)
    count = int(masks.sum())
    return {
        "object": "list", "model": body.model,
        "data": [{"object": "embedding", "index": index, "embedding": vector.tolist()}
                 for index, vector in enumerate(vectors)],
        "usage": {"prompt_tokens": count, "total_tokens": count},
    }
