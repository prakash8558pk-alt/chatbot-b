from bs4 import BeautifulSoup
import httpx
from fastapi import HTTPException

from vector_store import embed_knowledge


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
        candidates = soup.select("main, article, section, p, li, h1, h2, h3")
        text_parts: list[str] = []
        for element in candidates:
            text = element.get_text(" ", strip=True)
            if text and text not in text_parts:
                text_parts.append(text)

        body = "\n".join(text_parts[:400]).strip()
        if not body:
            raise HTTPException(status_code=400, detail="No usable text content was found on that page.")

        result = await embed_knowledge(client_id=client_id, text=f"{title}\n\n{body}", source=target_url)
        return {"title": title, "indexed_chunks": result.get("indexed_chunks", 0), "source": target_url}
    except HTTPException:
        raise
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=400, detail="Unable to fetch the website for scraping.") from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail="Unable to process scraped website.") from exc
