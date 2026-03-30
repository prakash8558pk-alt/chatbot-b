import asyncio
import hashlib
import ipaddress
import logging
import os
import re
import socket
from collections import deque
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup
from fastapi import HTTPException

from database import create_knowledge_chunks_deduped
from security import BLOCKED_OUTBOUND_HOSTS, BLOCKED_OUTBOUND_SUFFIXES, cleanse_untrusted_text
from vector_store import chunk_text, upsert_knowledge_records

logger = logging.getLogger(__name__)
SECURE_CRAWLER_USER_AGENT = os.getenv("SECURE_CRAWLER_USER_AGENT", "Mozilla/5.0 (compatible; AIPlatformCrawler/1.0)")

URL_RE = re.compile(r"^https?://", re.IGNORECASE)
MAX_PAGES_PER_SCAN = 50
MAX_HTML_BYTES = 5 * 1024 * 1024
HEAD_TIMEOUT_SECONDS = 5.0
GET_TIMEOUT_SECONDS = 10.0
SITEMAP_TIMEOUT_SECONDS = 10.0
CRAWL_DELAY_SECONDS = 1.0
JUNK_PATH_TOKENS = ("/cart", "/login", "/wp-admin", "/checkout")
HTML_CONTENT_TYPES = ("text/html", "application/xhtml+xml")
XML_CONTENT_TYPES = ("application/xml", "text/xml", "application/rss+xml")


def _normalize_domain(value: str) -> str:
    normalized = (value or "").strip().lower()
    if normalized.startswith("www."):
        normalized = normalized[4:]
    return normalized


def _same_domain(url: str, domain: str) -> bool:
    hostname = _normalize_domain(urlparse(url).hostname or "")
    return bool(hostname and hostname == domain)


def _looks_like_public_http_url(url: str) -> bool:
    return bool(URL_RE.match((url or "").strip()))


async def _assert_public_url(url: str) -> tuple[str, str]:
    candidate = (url or "").strip()
    if not _looks_like_public_http_url(candidate):
        raise HTTPException(status_code=400, detail="Website URL must start with http:// or https://")
    parsed = urlparse(candidate)
    hostname = (parsed.hostname or "").strip().lower()
    if not hostname:
        raise HTTPException(status_code=400, detail="Website URL is invalid.")
    if hostname in BLOCKED_OUTBOUND_HOSTS or hostname.endswith(BLOCKED_OUTBOUND_SUFFIXES):
        raise HTTPException(status_code=400, detail="Website URL cannot point to internal or local hosts.")
    try:
        literal_ip = ipaddress.ip_address(hostname)
    except ValueError:
        literal_ip = None
    if literal_ip is not None and (
        literal_ip.is_private
        or literal_ip.is_loopback
        or literal_ip.is_link_local
        or literal_ip.is_multicast
        or literal_ip.is_reserved
        or literal_ip.is_unspecified
    ):
        raise HTTPException(status_code=400, detail="Website URL cannot point to internal or reserved IP ranges.")
    try:
        resolved = await asyncio.to_thread(socket.getaddrinfo, hostname, None, proto=socket.IPPROTO_TCP)
    except socket.gaierror as exc:
        raise HTTPException(status_code=400, detail="Website domain could not be resolved.") from exc
    for entry in resolved:
        sockaddr = entry[4]
        if not sockaddr:
            continue
        ip_text = str(sockaddr[0]).strip()
        try:
            ip = ipaddress.ip_address(ip_text)
        except ValueError:
            continue
        if (
            ip.is_private
            or ip.is_loopback
            or ip.is_link_local
            or ip.is_multicast
            or ip.is_reserved
            or ip.is_unspecified
            or ip_text == "169.254.169.254"
        ):
            raise HTTPException(status_code=400, detail="Website URL cannot point to internal or reserved IP ranges.")
    return candidate, _normalize_domain(hostname)


def _is_junk_url(url: str) -> bool:
    parsed = urlparse(url)
    lowered_path = (parsed.path or "").lower()
    if parsed.query or parsed.fragment:
        return True
    return any(token in lowered_path for token in JUNK_PATH_TOKENS)


async def _preflight_head(
    http_client: httpx.AsyncClient,
    url: str,
    *,
    allowed_types: tuple[str, ...],
) -> str | None:
    try:
        response = await http_client.head(url, timeout=HEAD_TIMEOUT_SECONDS, follow_redirects=True)
    except (httpx.TimeoutException, httpx.HTTPError):
        return None
    if response.status_code >= 400 and response.status_code != 405:
        return None
    content_type = str(response.headers.get("content-type") or "").lower()
    if response.status_code != 405 and not any(token in content_type for token in allowed_types):
        return None
    content_length = str(response.headers.get("content-length") or "").strip()
    if content_length.isdigit() and int(content_length) > MAX_HTML_BYTES:
        return None
    return str(response.url)


async def _fetch_html_page(http_client: httpx.AsyncClient, url: str, domain: str) -> tuple[str, BeautifulSoup] | None:
    final_head_url = await _preflight_head(http_client, url, allowed_types=HTML_CONTENT_TYPES)
    if not final_head_url:
        return None
    if not _same_domain(final_head_url, domain) or _is_junk_url(final_head_url):
        return None
    try:
        response = await http_client.get(final_head_url, timeout=GET_TIMEOUT_SECONDS, follow_redirects=True)
        response.raise_for_status()
    except (httpx.TimeoutException, httpx.HTTPError):
        logger.warning("Crawler skipped URL due to fetch error: %s", final_head_url)
        return None
    content_type = str(response.headers.get("content-type") or "").lower()
    if not any(token in content_type for token in HTML_CONTENT_TYPES):
        return None
    if len(response.content) > MAX_HTML_BYTES:
        return None
    final_url = str(response.url)
    if not _same_domain(final_url, domain) or _is_junk_url(final_url):
        return None
    return final_url, BeautifulSoup(response.text, "html.parser")


async def _fetch_sitemap_urls(http_client: httpx.AsyncClient, root_url: str, domain: str) -> list[str]:
    sitemap_url = urljoin(root_url, "/sitemap.xml")
    final_head_url = await _preflight_head(http_client, sitemap_url, allowed_types=XML_CONTENT_TYPES)
    if not final_head_url:
        return []
    try:
        response = await http_client.get(final_head_url, timeout=SITEMAP_TIMEOUT_SECONDS, follow_redirects=True)
        response.raise_for_status()
    except (httpx.TimeoutException, httpx.HTTPError):
        return []
    if len(response.content) > MAX_HTML_BYTES:
        return []
    loc_matches = re.findall(r"<loc>(.*?)</loc>", response.text, flags=re.IGNORECASE)
    urls: list[str] = []
    for match in loc_matches:
        candidate = str(match or "").strip()
        if not candidate or not _same_domain(candidate, domain) or _is_junk_url(candidate):
            continue
        if candidate not in urls:
            urls.append(candidate)
        if len(urls) >= MAX_PAGES_PER_SCAN:
            break
    return urls


def _extract_page_links(soup: BeautifulSoup, base_url: str, domain: str) -> list[str]:
    urls: list[str] = []
    for anchor in soup.find_all("a", href=True):
        href = str(anchor.get("href") or "").strip()
        if not href or href.startswith(("mailto:", "tel:", "javascript:", "#")):
            continue
        resolved = urljoin(base_url, href)
        if not _same_domain(resolved, domain) or _is_junk_url(resolved):
            continue
        if resolved not in urls:
            urls.append(resolved)
        if len(urls) >= MAX_PAGES_PER_SCAN:
            break
    return urls


def _extract_page_title(soup: BeautifulSoup, fallback_url: str) -> str:
    if soup.title and soup.title.string:
        title = cleanse_untrusted_text(soup.title.string, max_length=180).strip()
        if title:
            return title
    heading = soup.find(["h1", "h2"])
    if heading:
        text = cleanse_untrusted_text(heading.get_text(" ", strip=True), max_length=180).strip()
        if text:
            return text
    return fallback_url


def _extract_page_text(soup: BeautifulSoup) -> str:
    for tag in soup(["script", "style", "noscript", "footer", "nav", "header", "aside", "form", "svg"]):
        tag.decompose()
    containers = soup.select("main, article")
    nodes = []
    if containers:
        for container in containers:
            nodes.extend(container.find_all(["h1", "h2", "h3", "h4", "h5", "h6", "p"]))
    else:
        root = soup.body or soup
        nodes = root.find_all(["h1", "h2", "h3", "h4", "h5", "h6", "p"])
    lines: list[str] = []
    for node in nodes:
        text = cleanse_untrusted_text(node.get_text(" ", strip=True), max_length=500).strip()
        if not text:
            continue
        if text not in lines:
            lines.append(text)
    return "\n\n".join(lines).strip()


def _chunk_page_text(title: str, page_url: str, text: str) -> list[dict[str, str]]:
    normalized = cleanse_untrusted_text(text, max_length=120000).strip()
    if not normalized:
        return []
    chunks = chunk_text(normalized, chunk_size=420, overlap=60)
    records: list[dict[str, str]] = []
    for chunk in chunks:
        clean_chunk = cleanse_untrusted_text(chunk, max_length=6000).strip()
        if len(clean_chunk.split()) < 40:
            continue
        chunk_text_with_link = f"{title}\n\n{clean_chunk}\n\n[DIRECT_ACTION_LINK: {page_url}]".strip()
        chunk_hash = hashlib.md5(chunk_text_with_link.encode("utf-8")).hexdigest()
        records.append(
            {
                "source_url": page_url,
                "chunk_text": chunk_text_with_link,
                "chunk_hash": chunk_hash,
            }
        )
    return records


async def scrape_website_to_knowledge_secure(client_id: str, url: str) -> dict[str, Any]:
    target_url, target_domain = await _assert_public_url(url)
    timeout = httpx.Timeout(GET_TIMEOUT_SECONDS)
    queue = deque([target_url])
    visited: set[str] = set()
    chunk_records: list[dict[str, str]] = []
    capture_preview_parts: list[str] = []

    async with httpx.AsyncClient(
        timeout=timeout,
        follow_redirects=True,
        headers={
            "User-Agent": SECURE_CRAWLER_USER_AGENT,
            "Accept-Language": "en-IN,en;q=0.9",
        },
    ) as http_client:
        sitemap_urls = await _fetch_sitemap_urls(http_client, target_url, target_domain)
        for sitemap_url in reversed(sitemap_urls):
            queue.appendleft(sitemap_url)

        while queue and len(visited) < MAX_PAGES_PER_SCAN:
            candidate_url = queue.popleft()
            if candidate_url in visited:
                continue
            visited.add(candidate_url)
            page_result = await _fetch_html_page(http_client, candidate_url, target_domain)
            if not page_result:
                continue
            final_url, soup = page_result
            page_title = _extract_page_title(soup, final_url)
            page_text = _extract_page_text(soup)
            if page_text:
                page_records = _chunk_page_text(page_title, final_url, page_text)
                chunk_records.extend(page_records)
                if page_records and len(capture_preview_parts) < 3:
                    capture_preview_parts.append(cleanse_untrusted_text(page_records[0]["chunk_text"], max_length=220))
            for discovered_url in _extract_page_links(soup, final_url, target_domain):
                if discovered_url not in visited and discovered_url not in queue and len(queue) + len(visited) < MAX_PAGES_PER_SCAN:
                    queue.append(discovered_url)
            await asyncio.sleep(CRAWL_DELAY_SECONDS)

    if not chunk_records:
        raise HTTPException(status_code=400, detail="No useful HTML knowledge was extracted from that website.")

    created_chunks = await create_knowledge_chunks_deduped(client_id, "scrape", chunk_records)
    vector_synced = await upsert_knowledge_records(created_chunks) if created_chunks else 0
    return {
        "title": _normalize_domain(urlparse(target_url).hostname or "") or "website",
        "indexed_chunks": len(created_chunks),
        "vector_synced": vector_synced,
        "source": target_url,
        "detected_category": "website",
        "capture_preview": " | ".join(capture_preview_parts)[:280],
        "visited_pages": len(visited),
    }
