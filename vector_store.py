import os
import logging
from datetime import datetime, timezone
from typing import Any

from openai import AsyncOpenAI
from upstash_vector import AsyncIndex

from ai_runtime import ensure_ai_request_allowed, estimate_text_tokens, record_ai_usage
from database import create_knowledge_chunks, fetch_all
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


def _knowledge_source_rank(source_type: str | None) -> int:
    normalized = str(source_type or "").strip().lower()
    if normalized in {"manual", "text", "internal_sop"}:
        return 0
    if normalized in {"business_profile"}:
        return 1
    if normalized in {"file", "pdf", "document"}:
        return 2
    if normalized in {"scrape", "crawl", "website", "site"}:
        return 4
    return 3


def _extract_result_score(item: Any) -> float:
    raw_score = getattr(item, "score", None)
    if raw_score is None and isinstance(item, dict):
        raw_score = item.get("score")
    try:
        return float(raw_score or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _is_low_signal_knowledge_text(text: str, source_type: str | None = None) -> bool:
    normalized = str(text or "").strip().lower()
    if not normalized:
        return True
    if str(source_type or "").strip().lower() not in {"scrape", "crawl", "website", "site"}:
        return False
    noisy_markers = (
        'unauthorized_action',
        'right-click and copy are disabled',
        'app_install_v4',
        '>_ production_repos',
        'ise thoda vistaar',
    )
    return any(marker in normalized for marker in noisy_markers)


def _question_tokens(question: str) -> list[str]:
    tokens = [token for token in ''.join(character.lower() if character.isalnum() else ' ' for character in str(question or '')).split() if len(token) >= 3]
    seen: set[str] = set()
    ordered: list[str] = []
    for token in tokens:
        if token in seen:
            continue
        seen.add(token)
        ordered.append(token)
    return ordered


async def _fallback_query_local_chunks(client_id: str, question: str, top_k: int = 4) -> list[str]:
    rows = await fetch_all(
        """
        SELECT chunk_text, source_type, sop_priority, sop_expires_at, archived_at, updated_at
        FROM knowledge_chunks
        WHERE COALESCE(admin_id, client_id) = ?
        ORDER BY datetime(updated_at) DESC, updated_at DESC
        LIMIT 160
        """,
        (client_id,),
    )
    tokens = _question_tokens(question)
    ranked: list[tuple[int, int, str]] = []
    for row in rows:
        metadata = {
            'text': row.get('chunk_text'),
            'source_type': row.get('source_type'),
            'sop_priority': row.get('sop_priority'),
            'sop_expires_at': row.get('sop_expires_at'),
            'archived_at': row.get('archived_at'),
        }
        text = str(metadata.get('text') or '').strip()
        source_type = metadata.get('source_type')
        if not text or _is_expired_or_archived(metadata) or _is_low_signal_knowledge_text(text, source_type):
            continue
        normalized_text = text.lower()
        token_hits = sum(1 for token in tokens if token in normalized_text)
        if tokens and token_hits == 0:
            continue
        priority_bias = 10 - min(_knowledge_source_rank(source_type), 9)
        if str(source_type or '').strip().lower() == 'internal_sop':
            priority_bias += 3 - min(_priority_rank(metadata.get('sop_priority')), 2)
        ranked.append((-(token_hits * 10 + priority_bias), _knowledge_source_rank(source_type), text))
    ranked.sort(key=lambda item: (item[0], item[1]))
    best_source_rank = min((source_rank for _, source_rank, _ in ranked), default=None)
    if best_source_rank is not None and best_source_rank <= 2:
        ranked = [item for item in ranked if item[1] == best_source_rank]
    snippets: list[str] = []
    for _, _, text in ranked:
        if text in snippets:
            continue
        snippets.append(text)
        if len(snippets) >= top_k:
            break
    return snippets


async def query_knowledge(client_id: str, question: str, top_k: int = 4) -> list[str]:
    if not question.strip():
        return []
    if vector_index is None or openai_client is None:
        return await _fallback_query_local_chunks(client_id, question, top_k=top_k)

    try:
        embedding = await create_embedding(question, client_id=client_id)
        sop_results = await vector_index.query(
            vector=embedding,
            top_k=max(top_k, 6),
            include_metadata=True,
            filter=f"client_id = '{client_id}' AND source_type = 'internal_sop'",
        )
        general_results = await vector_index.query(
            vector=embedding,
            top_k=max(top_k * 3, 12),
            include_metadata=True,
            filter=f"client_id = '{client_id}'",
        )
    except Exception:
        logger.exception('Vector knowledge query failed for client %s. Falling back to local search.', client_id)
        return await _fallback_query_local_chunks(client_id, question, top_k=top_k)

    sop_matches = _normalize_results(sop_results)
    matches = _normalize_results(general_results)
    snippets: list[str] = []
    ordered_sops = []
    for item in sop_matches:
        metadata = _metadata_from_result(item)
        if not metadata or not metadata.get("text") or _is_expired_or_archived(metadata):
            continue
        ordered_sops.append((item, metadata))
    ordered_sops.sort(key=lambda pair: (_priority_rank(pair[1].get("sop_priority")), -_extract_result_score(pair[0])))
    for _, metadata in ordered_sops:
        text = str(metadata["text"])
        if _is_low_signal_knowledge_text(text, metadata.get("source_type")):
            continue
        snippets.append(text)

    ranked_general: list[tuple[int, float, str]] = []
    for item in matches:
        metadata = _metadata_from_result(item)
        if not isinstance(metadata, dict) or not metadata.get("text") or _is_expired_or_archived(metadata):
            continue
        text = str(metadata["text"])
        if text in snippets or _is_low_signal_knowledge_text(text, metadata.get("source_type")):
            continue
        ranked_general.append((
            _knowledge_source_rank(metadata.get("source_type")),
            -_extract_result_score(item),
            text,
        ))
    ranked_general.sort(key=lambda item: (item[0], item[1]))
    best_source_rank = min((source_rank for source_rank, _, _ in ranked_general), default=None)
    if best_source_rank is not None and best_source_rank <= 2:
        ranked_general = [item for item in ranked_general if item[0] == best_source_rank]
    for _, _, text in ranked_general:
        if text in snippets:
            continue
        snippets.append(text)
        if len(snippets) >= top_k + len(ordered_sops):
            break
    return snippets[: max(top_k, len(ordered_sops))] or await _fallback_query_local_chunks(client_id, question, top_k=top_k)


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
