import os
import logging
from typing import Any

from openai import AsyncOpenAI
from upstash_vector import AsyncIndex

from database import create_knowledge_chunks
from env_loader import load_backend_env

load_backend_env()
logger = logging.getLogger(__name__)

openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY")) if os.getenv("OPENAI_API_KEY") else None
vector_index = None
if os.getenv("UPSTASH_VECTOR_REST_URL") and os.getenv("UPSTASH_VECTOR_REST_TOKEN"):
    vector_index = AsyncIndex(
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


async def upsert_knowledge_records(chunks: list[dict[str, Any]]) -> int:
    if not chunks:
        return 0
    if openai_client is None or vector_index is None:
        return 0

    vectors: list[dict[str, Any]] = []
    for chunk in chunks:
        chunk_text = str(chunk.get("chunk_text") or "").strip()
        if not chunk_text:
            continue
        embedding = await create_embedding(chunk_text)
        vectors.append(
            {
                "id": chunk["id"],
                "vector": embedding,
                "metadata": {
                    "client_id": chunk["client_id"],
                    "source": chunk.get("source_url"),
                    "source_type": chunk.get("source_type"),
                    "text": chunk_text,
                },
            }
        )

    if vectors:
        await vector_index.upsert(vectors=vectors)
    return len(vectors)


async def update_knowledge_record(chunk: dict[str, Any]) -> bool:
    if openai_client is None or vector_index is None:
        return False
    chunk_text = str(chunk.get("chunk_text") or "").strip()
    if not chunk_text:
        return False
    embedding = await create_embedding(chunk_text)
    return await vector_index.update(
        id=chunk["id"],
        vector=embedding,
        metadata={
            "client_id": chunk["client_id"],
            "source": chunk.get("source_url"),
            "source_type": chunk.get("source_type"),
            "text": chunk_text,
        },
    )


async def delete_knowledge_record(chunk_id: str) -> bool:
    if vector_index is None:
        return False
    result = await vector_index.delete(ids=chunk_id)
    return bool(getattr(result, "deleted", 0))


async def embed_knowledge(client_id: str, text: str, source: str, source_type: str = "manual") -> dict[str, Any]:
    if not text.strip():
        return {"indexed_chunks": 0, "source": source}

    chunks = chunk_text(text)
    created_chunks = await create_knowledge_chunks(client_id, source, source_type, chunks)
    indexed_chunks = 0
    warning_messages: list[str] = []

    if openai_client is None:
        warning_messages.append("OpenAI is not configured.")
    elif vector_index is None:
        warning_messages.append("Vector index is not configured.")
    else:
        try:
            indexed_chunks = await upsert_knowledge_records(created_chunks)
        except Exception:  # noqa: BLE001
            logger.exception("Knowledge vector sync failed for client %s source %s", client_id, source)
            warning_messages.append("Knowledge saved to database, but AI vector sync failed.")

    response: dict[str, Any] = {"indexed_chunks": len(created_chunks), "vector_synced": indexed_chunks, "source": source}
    if warning_messages:
        response["warning"] = " ".join(warning_messages)
    return response


async def query_knowledge(client_id: str, question: str, top_k: int = 4) -> list[str]:
    if vector_index is None or openai_client is None or not question.strip():
        return []

    embedding = await create_embedding(question)
    results = await vector_index.query(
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
    if vector_index is not None and hasattr(vector_index, "_client"):
        await vector_index._client.aclose()
    return None
