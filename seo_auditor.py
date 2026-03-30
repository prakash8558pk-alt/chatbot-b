import asyncio
import ipaddress
import os
import socket
from collections import Counter
from typing import Any
from urllib.parse import urlparse

import httpx
from bs4 import BeautifulSoup

try:
    from openai import AsyncOpenAI
except ImportError:  # pragma: no cover
    AsyncOpenAI = None

from security import sanitize_text

SEO_AUDITOR_TIMEOUT_SECONDS = 10
SEO_FIX_MODEL = os.getenv("SEO_FIX_MODEL", "gpt-4o-mini")
SEO_AUDITOR_USER_AGENT = os.getenv("SEO_AUDITOR_USER_AGENT", "Mozilla/5.0 (compatible; AIPlatformSEOAuditor/1.0)")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "")
BLOCKED_AUDITOR_HOSTS = {
    "localhost",
    "127.0.0.1",
    "0.0.0.0",
    "::1",
    "169.254.169.254",
    "metadata.google.internal",
    "metadata",
    "host.docker.internal",
}


def _safe_text(value: Any, max_length: int) -> str:
    return sanitize_text(value, max_length=max_length) or ""


def _is_public_ip(candidate: str) -> bool:
    try:
        ip = ipaddress.ip_address(candidate)
    except ValueError:
        return True
    return not (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


async def _validate_public_url(url: str) -> str:
    candidate = _safe_text(url, 2000)
    parsed = urlparse(candidate)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Enter a valid public URL.")
    hostname = (parsed.hostname or "").strip().lower()
    if not hostname or hostname in BLOCKED_AUDITOR_HOSTS or hostname.endswith((".local", ".internal", ".localhost")):
        raise ValueError("Private or internal hosts are not allowed.")
    try:
        infos = await asyncio.to_thread(socket.getaddrinfo, hostname, None)
    except OSError as exc:
        raise ValueError("Unable to resolve the target hostname.") from exc
    resolved = {info[4][0] for info in infos if info and len(info) >= 5 and info[4]}
    if not resolved or any(not _is_public_ip(ip) for ip in resolved):
        raise ValueError("Private or reserved IP addresses are not allowed.")
    return parsed._replace(fragment="").geturl()


def _build_local_suggestions(report: dict[str, Any]) -> list[str]:
    suggestions: list[str] = []
    if report.get("title_length", 0) < 20:
        suggestions.append("Expand the page title so it clearly explains the page topic and target keyword.")
    if report.get("meta_description_length", 0) < 80:
        suggestions.append("Write a stronger meta description with benefits, intent cues, and one clear CTA.")
    if report.get("h1_count", 0) != 1:
        suggestions.append("Use one focused H1 that matches the primary search intent for the page.")
    if report.get("images_missing_alt", 0) > 0:
        suggestions.append("Add descriptive alt text to all important images to improve accessibility and image SEO.")
    if not report.get("canonical_url"):
        suggestions.append("Add a canonical URL to reduce duplicate content risks.")
    if report.get("content_word_count", 0) < 250:
        suggestions.append("Increase the main body content with more specific value, FAQs, and trust details.")
    return suggestions[:4] or ["Maintain the current structure and keep metadata aligned with page intent."]


async def _generate_ai_suggestions(report: dict[str, Any]) -> list[str]:
    if not OPENAI_API_KEY or AsyncOpenAI is None:
        return _build_local_suggestions(report)
    summary = {
        "title": report.get("title"),
        "meta_description": report.get("meta_description"),
        "h1_headings": report.get("h1_headings"),
        "content_word_count": report.get("content_word_count"),
        "images_missing_alt": report.get("images_missing_alt"),
        "canonical_url": report.get("canonical_url"),
        "top_headings": report.get("top_headings"),
    }
    prompt = (
        "You are an SEO auditor. Using the JSON summary below, return exactly 4 short actionable SEO fixes as plain lines. "
        "Do not repeat metrics. Focus on the highest impact on-page improvements.\n\n"
        f"{summary}"
    )
    try:
        client = AsyncOpenAI(api_key=OPENAI_API_KEY)
        response = await client.responses.create(
            model=SEO_FIX_MODEL,
            input=prompt,
            max_output_tokens=180,
        )
        text = getattr(response, "output_text", "") or ""
        suggestions = [line.strip("- *\t ") for line in text.splitlines() if line.strip()]
        cleaned = []
        seen = set()
        for item in suggestions:
            normalized = item.lower()
            if normalized in seen:
                continue
            seen.add(normalized)
            cleaned.append(item)
        return cleaned[:4] or _build_local_suggestions(report)
    except Exception:
        return _build_local_suggestions(report)


async def audit_seo_url(url: str) -> dict[str, Any]:
    normalized_url = await _validate_public_url(url)
    async with httpx.AsyncClient(timeout=SEO_AUDITOR_TIMEOUT_SECONDS, follow_redirects=True) as client:
        response = await client.get(
            normalized_url,
            headers={"User-Agent": SEO_AUDITOR_USER_AGENT},
        )
        response.raise_for_status()
    html = response.text or ""
    soup = BeautifulSoup(html, "html.parser")
    title = _safe_text(soup.title.string if soup.title and soup.title.string else "", 255)
    meta_description = _safe_text(
        (soup.find("meta", attrs={"name": "description"}) or {}).get("content") if soup.find("meta", attrs={"name": "description"}) else "",
        320,
    )
    canonical_tag = soup.find("link", attrs={"rel": lambda value: value and "canonical" in str(value).lower()})
    canonical_url = _safe_text(canonical_tag.get("href") if canonical_tag else "", 2000)
    robots_tag = soup.find("meta", attrs={"name": lambda value: value and value.lower() == "robots"})
    robots_content = _safe_text(robots_tag.get("content") if robots_tag else "", 255).lower()
    h1_headings = [_safe_text(node.get_text(" ", strip=True), 180) for node in soup.find_all("h1")]
    heading_nodes = soup.find_all(["h1", "h2", "h3"])
    top_headings = []
    for node in heading_nodes:
        text = _safe_text(node.get_text(" ", strip=True), 180)
        if text:
            top_headings.append(text)
        if len(top_headings) >= 8:
            break
    images = soup.find_all("img")
    images_missing_alt = sum(1 for image in images if not _safe_text(image.get("alt"), 180))
    main_content = soup.find("main") or soup.find("article") or soup.body or soup
    text_content = _safe_text(main_content.get_text(" ", strip=True), 12000)
    content_word_count = len([word for word in text_content.split() if word.strip()])
    score = 0
    if 20 <= len(title) <= 65:
        score += 20
    elif title:
        score += 10
    if 80 <= len(meta_description) <= 170:
        score += 20
    elif meta_description:
        score += 10
    if len(h1_headings) == 1:
        score += 20
    elif h1_headings:
        score += 10
    if images:
        coverage = 1 - (images_missing_alt / max(len(images), 1))
        score += round(20 * max(0, coverage))
    else:
        score += 10
    if canonical_url:
        score += 10
    if "noindex" not in robots_content:
        score += 10
    if content_word_count >= 300:
        score += 20
    elif content_word_count >= 150:
        score += 10
    health_score = max(0, min(score, 100))
    keyword_counter = Counter(word.lower() for word in text_content.split() if len(word) > 4)
    top_keywords = [word for word, _count in keyword_counter.most_common(6)]
    report = {
        "url": normalized_url,
        "title": title,
        "title_length": len(title),
        "meta_description": meta_description,
        "meta_description_length": len(meta_description),
        "canonical_url": canonical_url,
        "robots": robots_content,
        "h1_count": len(h1_headings),
        "h1_headings": h1_headings[:3],
        "images_total": len(images),
        "images_missing_alt": images_missing_alt,
        "content_word_count": content_word_count,
        "top_headings": top_headings,
        "top_keywords": top_keywords,
        "health_score": health_score,
    }
    report["fix_suggestions"] = await _generate_ai_suggestions(report)
    return report
