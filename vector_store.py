import os
import logging
from datetime import datetime, timezone
from typing import Any

from openai import AsyncOpenAI
from upstash_vector import AsyncIndex

from ai_runtime import ensure_ai_request_allowed, estimate_text_tokens, record_ai_usage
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


def chunk_text(text: str, chunk_size: int = 450, overlap: int = 80) -> list[str]:
    normalized = text.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        return []

    paragraphs = [part.strip() for part in normalized.split("\n\n") if part.strip()]
    if not paragraphs:
        paragraphs = [" ".join(normalized.split())]

    chunks: list[str] = []
    current_parts: list[str] = []
    current_words = 0
    for paragraph in paragraphs:
        paragraph_words = len(paragraph.split())
        if current_parts and current_words + paragraph_words > chunk_size:
            chunks.append("\n\n".join(current_parts).strip())
            overlap_text = " ".join(" ".join(current_parts).split()[-overlap:]).strip()
            current_parts = [overlap_text, paragraph] if overlap_text else [paragraph]
            current_words = len(" ".join(current_parts).split())
            continue
        current_parts.append(paragraph)
        current_words += paragraph_words
    if current_parts:
        chunks.append("\n\n".join(current_parts).strip())
    return [chunk for chunk in chunks if chunk]


async def create_embedding(text: str, *, client_id: str | None = None) -> list[float]:
    if openai_client is None:
        raise RuntimeError("OPENAI_API_KEY is not configured.")
    if client_id:
        await ensure_ai_request_allowed(client_id, estimated_tokens=estimate_text_tokens(text))
    response = await openai_client.embeddings.create(
        model="text-embedding-3-small",
        input=text,
    )
    usage = getattr(response, "usage", None)
    prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
    total_tokens = int(getattr(usage, "total_tokens", 0) or prompt_tokens)
    if total_tokens > 0 and client_id:
        await record_ai_usage(
            client_id,
            provider="openai",
            model_name="text-embedding-3-small",
            total_tokens=total_tokens,
            prompt_tokens=prompt_tokens,
            completion_tokens=0,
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


def _build_vector_metadata(chunk: dict[str, Any], chunk_text: str) -> dict[str, Any]:
    metadata = {
        "client_id": chunk["client_id"],
        "source": chunk.get("source_url"),
        "source_type": chunk.get("source_type"),
        "text": chunk_text,
    }
    if chunk.get("sop_title"):
        metadata["sop_title"] = chunk.get("sop_title")
    if chunk.get("sop_category"):
        metadata["sop_category"] = chunk.get("sop_category")
    if chunk.get("sop_priority"):
        metadata["sop_priority"] = chunk.get("sop_priority")
    if chunk.get("sop_expires_at"):
        metadata["sop_expires_at"] = chunk.get("sop_expires_at")
    if chunk.get("archived_at"):
        metadata["archived_at"] = chunk.get("archived_at")
    return metadata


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
        embedding = await create_embedding(chunk_text, client_id=str(chunk.get("client_id") or ""))
        vectors.append(
            {
                "id": chunk["id"],
                "vector": embedding,
                "metadata": _build_vector_metadata(chunk, chunk_text),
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
    embedding = await create_embedding(chunk_text, client_id=str(chunk.get("client_id") or ""))
    return await vector_index.update(
        id=chunk["id"],
        vector=embedding,
        metadata=_build_vector_metadata(chunk, chunk_text),
    )


async def delete_knowledge_record(chunk_id: str) -> bool:
    if vector_index is None:
        return False
    result = await vector_index.delete(ids=chunk_id)
    return bool(getattr(result, "deleted", 0))


async def embed_knowledge(
    client_id: str,
    text: str,
    source: str,
    source_type: str = "manual",
    extra_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if not text.strip():
        return {"indexed_chunks": 0, "source": source}

    chunks = chunk_text(text)
    created_chunks = await create_knowledge_chunks(client_id, source, source_type, chunks, extra_metadata=extra_metadata)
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


def _metadata_from_result(item: Any) -> dict[str, Any] | None:
    metadata = getattr(item, "metadata", None)
    if metadata is None and isinstance(item, dict):
        metadata = item.get("metadata")
    return metadata if isinstance(metadata, dict) else None


def _is_expired_or_archived(metadata: dict[str, Any]) -> bool:
    if metadata.get("archived_at"):
        return True
    expiry = str(metadata.get("sop_expires_at") or "").strip()
    if not expiry:
        return False
    try:
        expires_at = datetime.fromisoformat(expiry.replace("Z", "+00:00"))
    except ValueError:
        return False
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    return expires_at <= datetime.now(timezone.utc)


def _priority_rank(value: str | None) -> int:
    normalized = str(value or "").strip().lower()
    if normalized == "high":
        return 0
    if normalized == "medium":
        return 1
    return 2


async def query_knowledge(client_id: str, question: str, top_k: int = 4) -> list[str]:
    if vector_index is None or openai_client is None or not question.strip():
        return []

    embedding = await create_embedding(question, client_id=client_id)
    sop_results = await vector_index.query(
        vector=embedding,
        top_k=max(top_k, 6),
        include_metadata=True,
        filter=f"client_id = '{client_id}' AND source_type = 'internal_sop'",
    )
    general_results = await vector_index.query(
        vector=embedding,
        top_k=max(top_k * 2, 8),
        include_metadata=True,
        filter=f"client_id = '{client_id}'",
    )
    sop_matches = _normalize_results(sop_results)
    matches = _normalize_results(general_results)
    snippets: list[str] = []
    ordered_sops = []
    for item in sop_matches:
        metadata = _metadata_from_result(item)
        if not metadata or not metadata.get("text") or _is_expired_or_archived(metadata):
            continue
        ordered_sops.append((item, metadata))
    ordered_sops.sort(key=lambda pair: _priority_rank(pair[1].get("sop_priority")))
    for _, metadata in ordered_sops:
        snippets.append(str(metadata["text"]))
    for item in matches:
        metadata = _metadata_from_result(item)
        if isinstance(metadata, dict) and metadata.get("text") and not _is_expired_or_archived(metadata):
            text = str(metadata["text"])
            if text in snippets:
                continue
            snippets.append(str(metadata["text"]))
        if len(snippets) >= top_k + len(ordered_sops):
            break
    return snippets[: max(top_k, len(ordered_sops))]


async def close_vector_resources() -> None:
    if vector_index is not None and hasattr(vector_index, "_client"):
        await vector_index._client.aclose()
    return None


async def get_vector_health() -> dict[str, Any]:
    if vector_index is None:
        return {"configured": False, "healthy": False, "detail": "Vector index is not configured."}
    try:
        info = await vector_index.info()
        return {
            "configured": True,
            "healthy": True,
            "detail": "ok",
            "index_size": getattr(info, "vector_count", None) if info is not None else None,
            "raw": info.__dict__ if hasattr(info, "__dict__") else str(info),
        }
    except Exception as exc:  # noqa: BLE001
        logger.exception("Vector health check failed.")
        return {"configured": True, "healthy": False, "detail": str(exc)}
