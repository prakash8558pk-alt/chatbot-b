import csv
import json
import re
import zipfile
import zlib
from io import BytesIO, StringIO
from pathlib import Path
from typing import Any
from xml.etree import ElementTree as ET


SUPPORTED_KNOWLEDGE_EXTENSIONS = {
    ".pdf": "pdf",
    ".txt": "text",
    ".md": "markdown",
    ".csv": "csv",
    ".json": "json",
    ".xlsx": "spreadsheet",
    ".docx": "document",
}
MAX_KNOWLEDGE_UPLOAD_BYTES = 10 * 1024 * 1024

_PDF_TEXT_TOKEN_RE = re.compile(r"\((.*?)(?<!\\)\)\s*Tj", re.S)
_PDF_TEXT_ARRAY_RE = re.compile(r"\[(.*?)\]\s*TJ", re.S)
_PDF_TEXT_PART_RE = re.compile(r"\((.*?)(?<!\\)\)", re.S)
_XML_NS = {"main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}


def _clean_text(value: str) -> str:
    return re.sub(r"\s+", " ", value or "").strip()


def _decode_pdf_literal(value: str) -> str:
    text = value.replace("\\(", "(").replace("\\)", ")").replace("\\n", "\n").replace("\\r", "\r").replace("\\t", "\t")
    return re.sub(r"\\([0-7]{1,3})", lambda match: chr(int(match.group(1), 8)), text)


def _extract_pdf_text(file_bytes: bytes) -> str:
    snippets: list[str] = []
    for raw_stream in re.findall(rb"stream\r?\n(.*?)\r?\nendstream", file_bytes, flags=re.S):
        candidates = [raw_stream]
        try:
            candidates.append(zlib.decompress(raw_stream))
        except Exception:
            pass
        for candidate in candidates:
            try:
                decoded = candidate.decode("latin-1", errors="ignore")
            except Exception:
                continue
            for token in _PDF_TEXT_TOKEN_RE.findall(decoded):
                snippets.append(_decode_pdf_literal(token))
            for array_token in _PDF_TEXT_ARRAY_RE.findall(decoded):
                for part in _PDF_TEXT_PART_RE.findall(array_token):
                    snippets.append(_decode_pdf_literal(part))
    return _clean_text(" ".join(snippets))


def _extract_docx_text(file_bytes: bytes) -> str:
    with zipfile.ZipFile(BytesIO(file_bytes)) as archive:
        xml_bytes = archive.read("word/document.xml")
    root = ET.fromstring(xml_bytes)
    texts = [node.text or "" for node in root.iter() if node.tag.endswith("}t")]
    return _clean_text(" ".join(texts))


def _extract_xlsx_text(file_bytes: bytes) -> str:
    with zipfile.ZipFile(BytesIO(file_bytes)) as archive:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in archive.namelist():
            shared_root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            for item in shared_root.findall("main:si", _XML_NS):
                value = "".join(node.text or "" for node in item.iter() if node.tag.endswith("}t"))
                shared_strings.append(value)

        rows: list[str] = []
        for name in archive.namelist():
            if not name.startswith("xl/worksheets/") or not name.endswith(".xml"):
                continue
            sheet_root = ET.fromstring(archive.read(name))
            for row in sheet_root.findall(".//main:row", _XML_NS):
                values: list[str] = []
                for cell in row.findall("main:c", _XML_NS):
                    cell_type = cell.attrib.get("t", "")
                    raw_value = cell.findtext("main:v", default="", namespaces=_XML_NS) or ""
                    if cell_type == "s" and raw_value.isdigit():
                        index = int(raw_value)
                        values.append(shared_strings[index] if 0 <= index < len(shared_strings) else raw_value)
                    else:
                        inline = "".join(node.text or "" for node in cell.iter() if node.tag.endswith("}t"))
                        values.append(inline or raw_value)
                cleaned_row = " | ".join(item.strip() for item in values if item and item.strip())
                if cleaned_row:
                    rows.append(cleaned_row)
        return _clean_text("\n".join(rows))


def _extract_csv_text(file_bytes: bytes) -> str:
    decoded = file_bytes.decode("utf-8", errors="ignore")
    reader = csv.reader(StringIO(decoded))
    rows = [" | ".join(cell.strip() for cell in row if cell and cell.strip()) for row in reader]
    return _clean_text("\n".join(row for row in rows if row))


def _extract_json_text(file_bytes: bytes) -> str:
    decoded = file_bytes.decode("utf-8", errors="ignore")
    payload = json.loads(decoded)
    return _clean_text(json.dumps(payload, ensure_ascii=True, indent=2))


def _extract_text_like(file_bytes: bytes) -> str:
    return _clean_text(file_bytes.decode("utf-8", errors="ignore"))


def _source_kind_from_extension(extension: str) -> str:
    return SUPPORTED_KNOWLEDGE_EXTENSIONS.get(extension, "document")


def extract_knowledge_file(file_bytes: bytes, filename: str | None, content_type: str | None) -> dict[str, Any]:
    safe_filename = (filename or "knowledge-file").strip() or "knowledge-file"
    extension = Path(safe_filename).suffix.lower()
    if extension not in SUPPORTED_KNOWLEDGE_EXTENSIONS:
        raise ValueError("Supported files: PDF, TXT, MD, CSV, JSON, XLSX, and DOCX.")
    if len(file_bytes) > MAX_KNOWLEDGE_UPLOAD_BYTES:
        raise ValueError("Knowledge file size must be 10MB or smaller.")

    if extension == ".pdf":
        extracted_text = _extract_pdf_text(file_bytes)
    elif extension == ".docx":
        extracted_text = _extract_docx_text(file_bytes)
    elif extension == ".xlsx":
        extracted_text = _extract_xlsx_text(file_bytes)
    elif extension == ".csv":
        extracted_text = _extract_csv_text(file_bytes)
    elif extension == ".json":
        extracted_text = _extract_json_text(file_bytes)
    else:
        extracted_text = _extract_text_like(file_bytes)

    extracted_text = extracted_text[:120000]
    if not extracted_text:
        raise ValueError("This file could not be read. Use a text-based PDF/DOCX/XLSX/CSV/TXT/JSON/MD file.")

    return {
        "filename": safe_filename,
        "source_label": f"Uploaded file: {safe_filename}",
        "source_type": _source_kind_from_extension(extension),
        "content_type": (content_type or "").strip().lower(),
        "text": extracted_text,
    }
