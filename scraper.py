import os
from pathlib import Path

from bs4 import BeautifulSoup
import httpx
from dotenv import load_dotenv
from fastapi import HTTPException
from openai import AsyncOpenAI

from vector_store import embed_knowledge

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY")) if os.getenv("OPENAI_API_KEY") else None


def _fallback_chunks(raw_text: str) -> str:
    lines: list[str] = []
    for block in raw_text.splitlines():
        cleaned = " ".join(block.split())
        if len(cleaned) < 35:
            continue
        lowered = cleaned.lower()
        if any(token in lowered for token in ("cookie", "privacy policy", "terms of service", "subscribe", "all rights reserved", "follow us")):
            continue
        lines.append(cleaned)
    return "\n".join(lines[:60]).strip()


async def _extract_high_signal_text(raw_text: str) -> str:
    candidate_text = raw_text.strip()
    if not candidate_text:
        return ""
    if openai_client is None:
        return _fallback_chunks(candidate_text)

    completion = await openai_client.chat.completions.create(
        model="gpt-4o-mini",
        temperature=0.1,
        messages=[
            {
                "role": "system",
                "content": (
                    "You are a ruthless data extractor. Analyze the provided HTML text. "
                    "IGNORE all navigation links, footers, disclaimers, cookie policies, and irrelevant filler. "
                    "Extract ONLY the core business value: Products, Pricing, Features, and FAQs. "
                    "Format them as distinct, high-signal, bite-sized factual chunks."
                ),
            },
            {
                "role": "user",
                "content": candidate_text[:24000],
            },
        ],
    )
    return (completion.choices[0].message.content or "").strip()


async def scrape_website_to_knowledge(client_id: str, url: str) -> dict:
    target_url = (url or "").strip()
    if not target_url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Provide a valid website URL including http:// or https://.")

    try:
        async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as http_client:
            response = await http_client.get(target_url)
            response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")
        for tag in soup(["script", "style", "noscript"]):
            tag.decompose()

        title = soup.title.string.strip() if soup.title and soup.title.string else target_url
        for tag in soup(["header", "footer", "nav", "aside", "form", "button"]):
            tag.decompose()

        candidates = soup.select("main, article, section, p, li, h1, h2, h3, h4, table, tr")
        text_parts: list[str] = []
        for element in candidates:
            text = element.get_text(" ", strip=True)
            if text and text not in text_parts:
                text_parts.append(text)

        body = "\n".join(text_parts[:500]).strip()
        if not body:
            raise HTTPException(status_code=400, detail="No usable text content was found on that page.")

        filtered_text = await _extract_high_signal_text(f"Page title: {title}\n\n{body}")
        if not filtered_text:
            raise HTTPException(status_code=400, detail="No high-signal business knowledge was found on that page.")

        result = await embed_knowledge(client_id=client_id, text=filtered_text, source=target_url, source_type="scrape")
        return {"title": title, "indexed_chunks": result.get("indexed_chunks", 0), "source": target_url}
    except HTTPException:
        raise
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=400, detail="Unable to fetch the website for scraping.") from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail="Unable to process scraped website.") from exc
