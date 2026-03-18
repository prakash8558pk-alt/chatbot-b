from bs4 import BeautifulSoup
import httpx

from vector_store import embed_knowledge


async def scrape_website_to_knowledge(client_id: str, url: str) -> dict:
    async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as http_client:
        response = await http_client.get(url)
        response.raise_for_status()

    soup = BeautifulSoup(response.text, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()

    title = soup.title.string.strip() if soup.title and soup.title.string else url
    candidates = soup.select("main, article, section, p, li, h1, h2, h3")
    text_parts: list[str] = []
    for element in candidates:
        text = element.get_text(" ", strip=True)
        if text and text not in text_parts:
            text_parts.append(text)
    body = "\n".join(text_parts[:400])
    result = await embed_knowledge(client_id=client_id, text=f"{title}\n\n{body}", source=url)
    return {"title": title, "indexed_chunks": result.get("indexed_chunks", 0), "source": url}
