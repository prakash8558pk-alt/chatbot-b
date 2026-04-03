import base64
import asyncio
import html
import math
import os
import re
import site
import sys
from io import BytesIO
from pathlib import Path
from typing import Any

from openai import AsyncOpenAI

_USER_SITE = site.getusersitepackages()
if _USER_SITE and _USER_SITE not in sys.path and Path(_USER_SITE).exists():
    sys.path.append(_USER_SITE)

try:
    import fitz  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    fitz = None

try:
    from pdf2image import convert_from_bytes  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    convert_from_bytes = None

try:
    import easyocr  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    easyocr = None


SUPPORTED_KNOWLEDGE_EXTENSIONS = {
    ".pdf": "pdf",
}
MAX_KNOWLEDGE_UPLOAD_BYTES = 10 * 1024 * 1024
MIN_DIRECT_TEXT_LENGTH = 10
MAX_PDF_PAGE_COUNT = 80
MAX_PDF_RENDER_PIXELS = 12_000_000
OCR_PAGE_TIMEOUT_SECONDS = 12
TOTAL_PDF_PROCESSING_TIMEOUT_SECONDS = 45
_BUTTON_NOISE_RE = re.compile(r"(?im)^\s*(click here|read more|download now|view more|apply now|know more)\s*$")
_DE_SPACING_RE = re.compile(r"\b(?:[A-Za-z]\s+){2,}[A-Za-z]\b")
_MULTISPACE_SPLIT_RE = re.compile(r"\s{2,}")
_LINE_ENDS_SENTENCE_RE = re.compile(r"[.!?:)]$")
_TABLE_LIKE_RE = re.compile(r"\S+\s{2,}\S+")
_OCR_READER = None
openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY")) if os.getenv("OPENAI_API_KEY") else None


def _clean_filename(filename: str | None) -> str:
    safe_filename = (filename or "knowledge-document.pdf").strip() or "knowledge-document.pdf"
    return safe_filename


def _normalize_text_lines(value: str) -> str:
    normalized = value or ""
    for _ in range(3):
        decoded = html.unescape(normalized)
        if decoded == normalized:
            break
        normalized = decoded
    normalized = normalized.replace("\r\n", "\n").replace("\r", "\n")
    normalized = normalized.replace("\x00", " ")
    normalized = re.sub(r"[ \t]+", " ", normalized)
    normalized = re.sub(r"\n{4,}", "\n\n\n", normalized)
    return normalized.strip()


def _fix_de_spaced_words(value: str) -> str:
    def _restore_word(match: re.Match[str]) -> str:
        token = match.group(0)
        compact = re.sub(r"\s+", "", token)
        return compact if compact.isalpha() else token

    return _DE_SPACING_RE.sub(_restore_word, value)


def _clean_pdf_line(line: str) -> str:
    cleaned = _fix_de_spaced_words(line.strip())
    cleaned = re.sub(r"\s*-\s*", "-", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned)
    return cleaned.strip()


def _looks_like_table(lines: list[str]) -> bool:
    if len(lines) < 2:
        return False
    score = 0
    for line in lines:
        if _TABLE_LIKE_RE.search(line):
            score += 1
    return score >= max(2, len(lines) - 1)


def _format_table_block(lines: list[str]) -> list[str]:
    rows: list[list[str]] = []
    for line in lines:
        parts = [part.strip(" |") for part in _MULTISPACE_SPLIT_RE.split(line.strip()) if part.strip(" |")]
        if len(parts) >= 2:
            rows.append(parts)
    if len(rows) < 2:
        return lines
    column_count = max(len(row) for row in rows)
    normalized_rows = [row + [""] * (column_count - len(row)) for row in rows]
    header = normalized_rows[0]
    divider = ["---"] * column_count
    body = normalized_rows[1:]
    markdown_rows = [
        f"| {' | '.join(header)} |",
        f"| {' | '.join(divider)} |",
        *[f"| {' | '.join(row)} |" for row in body],
    ]
    return markdown_rows


def _normalize_page_text(raw_text: str) -> str:
    lines = [_clean_pdf_line(line) for line in _normalize_text_lines(raw_text).split("\n")]
    lines = [line for line in lines if line and not _BUTTON_NOISE_RE.match(line)]
    if not lines:
        return ""

    blocks: list[list[str]] = []
    current_block: list[str] = []
    for line in lines:
        if not line:
            if current_block:
                blocks.append(current_block)
                current_block = []
            continue
        current_block.append(line)
    if current_block:
        blocks.append(current_block)

    normalized_blocks: list[str] = []
    for block in blocks:
        if _looks_like_table(block):
            normalized_blocks.append("\n".join(_format_table_block(block)))
            continue
        joined_lines: list[str] = []
        buffer = ""
        for line in block:
            if not buffer:
                buffer = line
                continue
            if _LINE_ENDS_SENTENCE_RE.search(buffer) or line.startswith("|"):
                joined_lines.append(buffer)
                buffer = line
            else:
                buffer = f"{buffer} {line}"
        if buffer:
            joined_lines.append(buffer)
        normalized_blocks.append("\n".join(joined_lines))

    return "\n\n".join(block for block in normalized_blocks if block.strip()).strip()


def _finalize_readable_text(value: str) -> str:
    normalized = value or ""
    for _ in range(3):
        decoded = html.unescape(normalized)
        if decoded == normalized:
            break
        normalized = decoded
    normalized = _fix_de_spaced_words(normalized)
    normalized = normalized.replace("\r\n", " ").replace("\r", " ").replace("\n", " ")
    normalized = re.sub(r"\s+", " ", normalized).strip()
    return normalized


def _get_easyocr_reader():
    global _OCR_READER
    if easyocr is None:
        return None
    if _OCR_READER is None:
        _OCR_READER = easyocr.Reader(["en", "hi"], gpu=False)
    return _OCR_READER


def _estimated_page_pixels(page: Any, *, dpi: float) -> int:
    rect = page.rect
    width_inches = max(float(rect.width) / 72.0, 0.01)
    height_inches = max(float(rect.height) / 72.0, 0.01)
    return int(width_inches * dpi * height_inches * dpi)


def _safe_render_dpi(page: Any, *, preferred_dpi: float = 180.0) -> int:
    estimated_pixels = _estimated_page_pixels(page, dpi=preferred_dpi)
    if estimated_pixels <= MAX_PDF_RENDER_PIXELS:
        return int(preferred_dpi)
    rect = page.rect
    area_inches = max((float(rect.width) / 72.0) * (float(rect.height) / 72.0), 0.01)
    max_dpi = math.sqrt(MAX_PDF_RENDER_PIXELS / area_inches)
    return max(96, int(min(preferred_dpi, max_dpi)))


def _ocr_pdf_page(file_bytes: bytes, page_number: int) -> str:
    if convert_from_bytes is None or easyocr is None:
        return ""
    reader = _get_easyocr_reader()
    if reader is None:
        return ""
    try:
        images = convert_from_bytes(file_bytes, first_page=page_number, last_page=page_number, dpi=220)
    except Exception:
        return ""
    page_fragments: list[str] = []
    for image in images:
        try:
            results = reader.readtext(image, detail=0, paragraph=True)
        except Exception:
            continue
        page_fragments.extend(str(item).strip() for item in results if str(item).strip())
    return "\n".join(page_fragments).strip()


async def _ocr_pdf_page_with_openai(page: Any) -> str:
    if openai_client is None:
        return ""
    try:
        pixmap = page.get_pixmap(dpi=_safe_render_dpi(page), alpha=False)
        image_bytes = pixmap.tobytes("png")
    except Exception:
        return ""
    image_b64 = base64.b64encode(image_bytes).decode("ascii")
    try:
        response = await asyncio.wait_for(
            openai_client.chat.completions.create(
                model="gpt-4o-mini",
                temperature=0,
                messages=[
                    {
                        "role": "system",
                        "content": "Extract readable text from this scanned PDF page. Preserve headings, columns, and labels as best as possible. Return only the extracted text.",
                    },
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "Extract the text from this PDF page image. Return only plain text."},
                            {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{image_b64}"}},
                        ],
                    },
                ],
                max_tokens=1200,
            ),
            timeout=OCR_PAGE_TIMEOUT_SECONDS,
        )
    except Exception:
        return ""
    return str(response.choices[0].message.content or "").strip() if response.choices else ""


def _extract_pdf_pages(file_bytes: bytes) -> tuple[list[str], bool]:
    if fitz is None:
        raise ValueError("PDF parser is not configured on the server.")
    document = fitz.open(stream=file_bytes, filetype="pdf")
    ocr_used = False
    page_texts: list[str] = []
    try:
        for page_index in range(document.page_count):
            page_number = page_index + 1
            page = document.load_page(page_index)
            extracted = _normalize_page_text(page.get_text("text"))
            if len(re.sub(r"\s+", "", extracted)) < MIN_DIRECT_TEXT_LENGTH:
                ocr_text = _normalize_page_text(_ocr_pdf_page(file_bytes, page_number))
                if ocr_text:
                    extracted = ocr_text
                    ocr_used = True
            if extracted:
                page_texts.append(f"Page {page_number}\n{extracted}".strip())
    finally:
        document.close()
    return page_texts, ocr_used


def _semantic_chunk_text(text: str, *, target_words: int = 380, max_words: int = 520) -> list[str]:
    paragraphs = [part.strip() for part in re.split(r"\n{2,}", text) if part.strip()]
    if not paragraphs:
        return []

    chunks: list[str] = []
    current_parts: list[str] = []
    current_words = 0
    for paragraph in paragraphs:
        paragraph_words = len(paragraph.split())
        if current_parts and current_words + paragraph_words > max_words:
            chunks.append("\n\n".join(current_parts).strip())
            current_parts = [paragraph]
            current_words = paragraph_words
            continue
        current_parts.append(paragraph)
        current_words += paragraph_words
        if current_words >= target_words:
            chunks.append("\n\n".join(current_parts).strip())
            current_parts = []
            current_words = 0
    if current_parts:
        chunks.append("\n\n".join(current_parts).strip())
    return [_finalize_readable_text(chunk) for chunk in chunks if chunk]


def extract_knowledge_file(file_bytes: bytes, filename: str | None, content_type: str | None) -> dict[str, Any]:
    safe_filename = _clean_filename(filename)
    extension = Path(safe_filename).suffix.lower()
    normalized_content_type = (content_type or "").strip().lower()

    if extension != ".pdf" or normalized_content_type not in {"application/pdf", "application/x-pdf", ""}:
        raise ValueError("Sirf PDF files allowed hain.")
    if len(file_bytes) > MAX_KNOWLEDGE_UPLOAD_BYTES:
        raise ValueError("PDF file size must be 10MB or smaller.")

    page_texts, ocr_used = _extract_pdf_pages(file_bytes)
    combined_text = "\n\n".join(page_texts).strip()
    if not combined_text:
        raise ValueError("PDF text read nahi ho saka. Please upload a clearer PDF document.")

    semantic_chunks = _semantic_chunk_text(combined_text)
    if not semantic_chunks:
        raise ValueError("PDF text read nahi ho saka. Please upload a clearer PDF document.")

    warning = None
    if ocr_used:
        warning = "OCR fallback used for scanned PDF pages."
    elif convert_from_bytes is None or easyocr is None:
        warning = "Scanned-image OCR fallback is currently disabled on this deployment. Text-based PDFs work best right now."
    return {
        "filename": safe_filename,
        "source_label": f"Uploaded file: {safe_filename}",
        "source_type": "pdf",
        "content_type": "application/pdf",
        "text": "\n\n".join(semantic_chunks),
        "chunks": semantic_chunks,
        "warning": warning,
    }


def inspect_pdf_training_payload(
    file_bytes: bytes,
    filename: str | None,
    content_type: str | None,
) -> dict[str, Any]:
    safe_filename = _clean_filename(filename)
    extension = Path(safe_filename).suffix.lower()
    normalized_content_type = (content_type or "").strip().lower()
    if extension != ".pdf" or normalized_content_type not in {"application/pdf", "application/x-pdf", ""}:
        raise ValueError("Sirf PDF files allowed hain.")
    if len(file_bytes) > MAX_KNOWLEDGE_UPLOAD_BYTES:
        raise ValueError("PDF file size must be 10MB or smaller.")
    if fitz is None:
        raise ValueError("PDF parser is not configured on the server.")

    warnings: list[str] = []
    page_plans: list[dict[str, Any]] = []
    document = fitz.open(stream=file_bytes, filetype="pdf")
    try:
        total_pages = document.page_count
        processable_pages = min(total_pages, MAX_PDF_PAGE_COUNT)
        if total_pages > MAX_PDF_PAGE_COUNT:
            warnings.append(f"Large PDF detected. Only the first {MAX_PDF_PAGE_COUNT} pages will be processed.")
        for page_index in range(processable_pages):
            page_number = page_index + 1
            page = document.load_page(page_index)
            extracted = _normalize_page_text(page.get_text("text"))
            is_text_page = len(re.sub(r"\s+", "", extracted)) >= MIN_DIRECT_TEXT_LENGTH
            page_plans.append(
                {
                    "page_number": page_number,
                    "direct_text": extracted,
                    "needs_ocr": not is_text_page,
                }
            )
    finally:
        document.close()

    text_page_count = sum(1 for plan in page_plans if not plan["needs_ocr"])
    ocr_page_count = sum(1 for plan in page_plans if plan["needs_ocr"])
    return {
        "filename": safe_filename,
        "source_label": f"Uploaded file: {safe_filename}",
        "source_type": "pdf",
        "content_type": "application/pdf",
        "total_pages": total_pages,
        "processable_pages": len(page_plans),
        "text_page_count": text_page_count,
        "ocr_page_count": ocr_page_count,
        "page_plans": page_plans,
        "warning": " ".join(warnings).strip() or None,
    }


async def extract_pdf_training_payload(
    file_bytes: bytes,
    inspection: dict[str, Any],
    *,
    reserved_text_pages: int,
    reserved_ocr_pages: int,
) -> dict[str, Any]:
    warnings: list[str] = []
    existing_warning = str(inspection.get("warning") or "").strip()
    if existing_warning:
        warnings.append(existing_warning)

    text_used = 0
    ocr_used = 0
    skipped_text_pages = 0
    skipped_ocr_pages = 0
    page_texts: list[str] = []
    page_plans = inspection.get("page_plans") if isinstance(inspection.get("page_plans"), list) else []
    remaining_text_pages = max(0, int(reserved_text_pages))
    remaining_ocr_pages = max(0, int(reserved_ocr_pages))

    async def _run() -> None:
        nonlocal text_used, ocr_used, skipped_text_pages, skipped_ocr_pages, remaining_text_pages, remaining_ocr_pages
        document = fitz.open(stream=file_bytes, filetype="pdf")
        try:
            for page_index, plan in enumerate(page_plans):
                page_number = int(plan.get("page_number") or page_index + 1)
                if not bool(plan.get("needs_ocr")):
                    direct_text = str(plan.get("direct_text") or "").strip()
                    if remaining_text_pages <= 0:
                        skipped_text_pages += 1
                        continue
                    if direct_text:
                        text_used += 1
                        page_texts.append(f"Page {page_number}\n{direct_text}".strip())
                        remaining_text_pages -= 1
                    continue

                if remaining_ocr_pages <= 0:
                    skipped_ocr_pages += 1
                    continue
                page = document.load_page(page_index)
                ocr_text = _normalize_page_text(await _ocr_pdf_page_with_openai(page))
                if not ocr_text:
                    ocr_text = _normalize_page_text(_ocr_pdf_page(file_bytes, page_number))
                if not ocr_text:
                    skipped_ocr_pages += 1
                    remaining_ocr_pages -= 1
                    continue
                ocr_used += 1
                remaining_ocr_pages -= 1
                page_texts.append(f"Page {page_number}\n{ocr_text}".strip())
        finally:
            document.close()

    try:
        await asyncio.wait_for(_run(), timeout=TOTAL_PDF_PROCESSING_TIMEOUT_SECONDS)
    except asyncio.TimeoutError as exc:
        raise ValueError("PDF processing timed out. Try a smaller PDF or split it into parts.") from exc

    combined_text = "\n\n".join(page_texts).strip()
    if not combined_text:
        raise ValueError("PDF process nahi ho saka. Quota exhausted ya readable text unavailable.")
    semantic_chunks = _semantic_chunk_text(combined_text)
    if not semantic_chunks:
        raise ValueError("PDF text read nahi ho saka. Please upload a clearer PDF document.")
    if ocr_used:
        warnings.append("Smart OCR used on scanned PDF pages.")
    if skipped_text_pages or skipped_ocr_pages:
        warnings.append(f"Quota reached. Only {text_used + ocr_used} pages were processed. Upgrade to process more.")
    return {
        "filename": inspection["filename"],
        "source_label": inspection["source_label"],
        "source_type": inspection["source_type"],
        "content_type": inspection["content_type"],
        "text": "\n\n".join(semantic_chunks),
        "chunks": semantic_chunks,
        "warning": " ".join(warnings).strip() or None,
        "quota_usage": {
            "text_processed": text_used,
            "ocr_processed": ocr_used,
            "text_skipped": skipped_text_pages,
            "ocr_skipped": skipped_ocr_pages,
            "total_pages": int(inspection.get("total_pages") or (text_used + ocr_used + skipped_text_pages + skipped_ocr_pages)),
            "processed_pages": text_used + ocr_used,
        },
    }
