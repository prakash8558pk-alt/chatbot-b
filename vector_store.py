import os
import uuid
from asyncio import to_thread
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from openai import AsyncOpenAI
from upstash_vector import Index

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY")) if os.getenv("OPENAI_API_KEY") else None
vector_index = None
if os.getenv("UPSTASH_VECTOR_REST_URL") and os.getenv("UPSTASH_VECTOR_REST_TOKEN"):
    vector_index = Index(
        url=os.getenv("UPSTASH_VECTOR_REST_URL"),
        token=os.getenv("UPSTASH_VECTOR_REST_TOKEN"),
    )


def chunk_text(text: str, chunk_size: int = 1200, overlap: int = 200) -> list[str]:
    cleaned = " ".join(text.split())
    if not cleaned:
        return []
    chunks: list[str] = []
    start = 0
    while start < len(cleaned):
        end = min(len(cleaned), start + chunk_size)
        chunks.append(cleaned[start:end])
        if end == len(cleaned):
            break
        start = max(0, end - overlap)
    return chunks


async def create_embedding(text: str) -> list[float]:
    if openai_client is None:
        raise RuntimeError("OPENAI_API_KEY is not configured.")
    response = await openai_client.embeddings.create(
        model="text-embedding-3-small",
        input=text,
    )
    return response.data[0].embedding


def _normalize_results(raw_result: Any) -> list[Any]:
    if raw_result is None:
        return []
    if isinstance(raw_result, dict):
        result = raw_result.get("result")
        if isinstance(result, list):
            return result
        if isinstance(result, dict):
            return result.get("vectors", [])
    if hasattr(raw_result, "result"):
        result = getattr(raw_result, "result")
        if isinstance(result, list):
            return result
        if hasattr(result, "vectors"):
            return list(result.vectors)
    if isinstance(raw_result, list):
        return raw_result
    return []


async def embed_knowledge(client_id: str, text: str, source: str) -> dict[str, Any]:
    if not text.strip():
        return {"indexed_chunks": 0, "source": source}
    if openai_client is None:
        return {"indexed_chunks": 0, "source": source, "warning": "OpenAI is not configured."}
    if vector_index is None:
        return {"indexed_chunks": 0, "source": source, "warning": "Vector index is not configured."}

    chunks = chunk_text(text)
    vectors: list[tuple[str, list[float], dict[str, Any]]] = []
    for chunk in chunks:
        embedding = await create_embedding(chunk)
        vectors.append(
            (
                str(uuid.uuid4()),
                embedding,
                {
                    "client_id": client_id,
                    "source": source,
                    "text": chunk,
                },
            )
        )

    if vectors:
        await to_thread(vector_index.upsert, vectors=vectors)

    return {"indexed_chunks": len(vectors), "source": source}


async def query_knowledge(client_id: str, question: str, top_k: int = 4) -> list[str]:
    if vector_index is None or openai_client is None or not question.strip():
        return []

    embedding = await create_embedding(question)
    results = await to_thread(
        vector_index.query,
        vector=embedding,
        top_k=top_k,
        include_metadata=True,
        filter=f"client_id = '{client_id}'",
    )
    matches = _normalize_results(results)
    snippets: list[str] = []
    for item in matches:
        metadata = getattr(item, "metadata", None)
        if metadata is None and isinstance(item, dict):
            metadata = item.get("metadata")
        if isinstance(metadata, dict) and metadata.get("text"):
            snippets.append(str(metadata["text"]))
    return snippets


async def close_vector_resources() -> None:
    return None
