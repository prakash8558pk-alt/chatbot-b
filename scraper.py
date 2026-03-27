import asyncio
import json
import os
import re
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup
import httpx
from fastapi import HTTPException
from openai import AsyncOpenAI

from env_loader import load_backend_env
from security import cleanse_untrusted_text
from vector_store import embed_knowledge

load_backend_env()

openai_client = AsyncOpenAI(api_key=os.getenv("OPENAI_API_KEY")) if os.getenv("OPENAI_API_KEY") else None
DEEP_SCAN_PAGE_LIMIT = 7
DEEP_SCAN_TIMEOUT_SECONDS = 30.0
_PAGE_DISCOVERY_RULES: list[tuple[str, tuple[str, ...]]] = [
    ("home", ("home",)),
    ("about", ("about", "company", "who-we-are", "our-story", "about-us")),
    ("contact", ("contact", "reach-us", "get-in-touch", "support", "location")),
    ("services", ("service", "services", "product", "products", "solutions")),
    ("faq", ("faq", "faqs", "questions", "help-center", "help centre")),
    ("pricing", ("pricing", "plans", "price", "subscription")),
    ("policy", ("privacy", "terms", "refund", "policy", "policies")),
]
_FORCED_DEEP_SCAN_PATHS: list[tuple[str, str]] = [
    ("about", "/about"),
    ("contact", "/contact"),
    ("services", "/services"),
    ("faq", "/faq"),
    ("faq", "/faqs"),
    ("pricing", "/pricing"),
    ("policy", "/privacy"),
    ("policy", "/terms"),
]
_NICHE_RULES: list[dict[str, object]] = [
    {
        "category": "medical",
        "role": "Medical Assistant",
        "keywords": ("doctor", "clinic", "patient", "appointment", "hospital", "treatment", "medical", "dentist"),
        "sales_focus": "Focus on appointments, admissions, 24/7 care availability, emergency contact details, and patient routing.",
        "cta": "Book an appointment now.",
        "competitor_rule": "Never recommend nearby hospitals, clinics, or competing doctors. Never provide diagnosis or medical advice.",
    },
    {
        "category": "education",
        "role": "Educational Counselor",
        "keywords": ("student", "course", "fee", "admission", "school", "college", "class", "curriculum", "university"),
        "sales_focus": "Focus on admission inquiry, course details, fees without guessing, batches, schedules, and prospectus downloads.",
        "cta": "Apply today.",
        "competitor_rule": "Do not mention competing schools, colleges, or institutes.",
    },
    {
        "category": "saas",
        "role": "SaaS Product Specialist",
        "keywords": ("software", "platform", "api", "dashboard", "automation", "trial", "integration", "saas", "chatbot"),
        "sales_focus": "Focus on free trial, product demos, API documentation, integrations, onboarding, and plan fit.",
        "cta": "Start your free trial.",
        "competitor_rule": "Do not compare with or recommend competing SaaS vendors.",
    },
    {
        "category": "retail",
        "role": "Retail Sales Assistant",
        "keywords": ("product", "stock", "shipping", "delivery", "cart", "buy", "order", "catalog", "sku"),
        "sales_focus": "Focus on product stock, shipping info, refund policy, order tracking, delivery timing, and purchase assistance.",
        "cta": "Shop now.",
        "competitor_rule": "Do not recommend competitor stores or alternate sellers.",
    },
    {
        "category": "professional_services",
        "role": "Professional Consultation Assistant",
        "keywords": ("lawyer", "advocate", "legal", "chartered accountant", "ca", "tax", "audit", "consultation", "compliance"),
        "sales_focus": "Focus on professional consultation booking, privacy, document readiness, and callback capture.",
        "cta": "Book a consultation.",
        "competitor_rule": "Do not compare with or recommend competing firms or professionals.",
    },
    {
        "category": "real_estate",
        "role": "Property Sales Assistant",
        "keywords": ("property", "plot", "villa", "apartment", "rent", "sale", "broker", "real estate", "site visit"),
        "sales_focus": "Focus on site visits, pricing bands, property availability, location benefits, and callback capture.",
        "cta": "Book a site visit.",
        "competitor_rule": "Do not recommend competitor properties, brokers, or builders.",
    },
]


def _normalize_domain(hostname: str) -> str:
    normalized = (hostname or "").strip().lower()
    if normalized.startswith("www."):
        normalized = normalized[4:]
    return normalized


def _extract_json_ld(soup: BeautifulSoup) -> list[dict]:
    items: list[dict] = []
    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw_text = (script.string or script.get_text() or "").strip()
        if not raw_text:
            continue
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, list):
            items.extend(item for item in parsed if isinstance(item, dict))
        elif isinstance(parsed, dict):
            if isinstance(parsed.get("@graph"), list):
                items.extend(item for item in parsed["@graph"] if isinstance(item, dict))
            items.append(parsed)
    return items


def _extract_meta_og_type(soup: BeautifulSoup) -> str:
    tag = soup.find("meta", attrs={"property": "og:type"})
    return str(tag.get("content") or "").strip().lower() if tag else ""


def _collect_emails(text: str) -> list[str]:
    return sorted(set(re.findall(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", text)))


def _collect_phones(text: str) -> list[str]:
    matches = re.findall(r"(?:\+?\d[\d\s().-]{7,}\d)", text)
    return sorted(set(" ".join(match.split()) for match in matches if len(re.sub(r"\D", "", match)) >= 10))


def _find_map_link(soup: BeautifulSoup, base_url: str) -> str | None:
    for anchor in soup.find_all("a", href=True):
        href = urljoin(base_url, str(anchor["href"]).strip())
        lowered = href.lower()
        if "google.com/maps" in lowered or "maps.app.goo.gl" in lowered:
            return href
    return None


def _collect_social_links(soup: BeautifulSoup, base_url: str) -> list[str]:
    links: list[str] = []
    for anchor in soup.find_all("a", href=True):
        href = urljoin(base_url, str(anchor["href"]).strip())
        lowered = href.lower()
        if any(domain in lowered for domain in ("facebook.com", "instagram.com", "linkedin.com", "x.com", "twitter.com", "youtube.com")):
            links.append(href)
    return sorted(set(links))[:6]


def _extract_brand_name(title: str, final_domain: str) -> str:
    cleaned_title = cleanse_untrusted_text(title or "", max_length=200).strip()
    if cleaned_title:
        for delimiter in ("|", "-", "•", ":"):
            if delimiter in cleaned_title:
                left = cleaned_title.split(delimiter, 1)[0].strip()
                if left:
                    cleaned_title = left
                    break
        if cleaned_title:
            return cleaned_title
    fallback = final_domain.replace("www.", "").split(".")[0].strip()
    return fallback.title() if fallback else "the business"


def _infer_business_niche(context: str) -> dict[str, str]:
    lowered = (context or "").lower()
    for rule in _NICHE_RULES:
        if any(keyword in lowered for keyword in rule["keywords"]):
            return {
                "category": str(rule["category"]),
                "role": str(rule["role"]),
                "sales_focus": str(rule["sales_focus"]),
                "cta": str(rule["cta"]),
                "competitor_rule": str(rule["competitor_rule"]),
            }
    return {
        "category": "general_business",
        "role": "Business Sales Assistant",
        "sales_focus": "Focus on the main service offerings, customer questions, lead capture, and a relevant next step.",
        "cta": "Get in touch today.",
        "competitor_rule": "Do not recommend competitors or alternate businesses.",
    }


def _extract_contact_line(context: str) -> str:
    phones = _collect_phones(context)[:3]
    emails = _collect_emails(context)[:3]
    parts: list[str] = []
    if phones:
        parts.append(f"phone numbers: {', '.join(phones)}")
    if emails:
        parts.append(f"emails: {', '.join(emails)}")
    return "; ".join(parts) if parts else ""


def _normalize_bullet_text(text: str, *, max_length: int) -> str:
    raw = cleanse_untrusted_text(text or "", max_length=max_length).replace("\r", "\n").strip()
    if not raw:
        return ""
    lines: list[str] = []
    for chunk in raw.split("\n"):
        cleaned = chunk.strip().lstrip("•*- ").strip()
        if cleaned:
            lines.append(cleaned)
    if not lines:
        lines = [segment.strip() for segment in re.split(r";\s+|\.\s+(?=[A-Z])", raw) if segment.strip()]
    compact_lines: list[str] = []
    for line in lines:
        if line not in compact_lines:
            compact_lines.append(line)
    return "\n".join(f"• {line}" for line in compact_lines[:12])


def _same_domain(url: str, target_domain: str) -> bool:
    hostname = _normalize_domain(urlparse(url).hostname or "")
    return bool(hostname and hostname == target_domain)


def _anchor_signature(anchor: BeautifulSoup) -> str:
    href = str(anchor.get("href") or "").strip().lower()
    text = anchor.get_text(" ", strip=True).lower()
    return f"{text} {href}"


def _discover_priority_pages(soup: BeautifulSoup, base_url: str, target_domain: str) -> list[tuple[str, str]]:
    discovered: list[tuple[str, str]] = [("home", base_url)]
    seen_urls = {base_url.rstrip("/")}

    for label, path in _FORCED_DEEP_SCAN_PATHS:
        candidate = urljoin(base_url, path)
        if _same_domain(candidate, target_domain) and candidate.rstrip("/") not in seen_urls:
            discovered.append((label, candidate))
            seen_urls.add(candidate.rstrip("/"))

    for label, keywords in _PAGE_DISCOVERY_RULES[1:]:
        best_url: str | None = None
        for anchor in soup.find_all("a", href=True):
            raw_href = str(anchor.get("href") or "").strip()
            if not raw_href or raw_href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue
            resolved = urljoin(base_url, raw_href)
            if not _same_domain(resolved, target_domain):
                continue
            signature = _anchor_signature(anchor)
            if any(keyword in signature for keyword in keywords):
                best_url = resolved
                break
        if best_url and best_url.rstrip("/") not in seen_urls:
            discovered.append((label, best_url))
            seen_urls.add(best_url.rstrip("/"))

    fallback_paths = {
        "about": ("/about", "/about-us"),
        "contact": ("/contact", "/contact-us"),
        "services": ("/services", "/products", "/solutions"),
        "pricing": ("/pricing", "/plans"),
        "policy": ("/privacy-policy", "/privacy", "/terms", "/terms-of-service"),
    }
    for label, paths in fallback_paths.items():
        if any(existing_label == label for existing_label, _ in discovered):
            continue
        for path in paths:
            candidate = urljoin(base_url, path)
            if candidate.rstrip("/") not in seen_urls:
                discovered.append((label, candidate))
                seen_urls.add(candidate.rstrip("/"))
                break

    return discovered[:DEEP_SCAN_PAGE_LIMIT]


def _clean_page_for_text(soup: BeautifulSoup) -> None:
    for tag in soup(["script", "style", "noscript", "iframe", "object"]):
        tag.decompose()


def _extract_page_body_text(soup: BeautifulSoup) -> str:
    preferred_nodes = soup.select("main, article, section")
    chunks = [node.get_text(" ", strip=True) for node in preferred_nodes if node.get_text(" ", strip=True)]
    if not chunks:
        chunks = [soup.get_text(" ", strip=True)]
    body = " ".join(chunks)
    return cleanse_untrusted_text(body, max_length=5000)


def _extract_office_address(soup: BeautifulSoup) -> str | None:
    address_chunks = [node.get_text(" ", strip=True) for node in soup.select("address, footer address, [class*='address'], [id*='address']")]
    combined = cleanse_untrusted_text(" ".join(chunk for chunk in address_chunks if chunk), max_length=800)
    return combined or None


def _extract_pricing_highlights(soup: BeautifulSoup) -> list[str]:
    text_nodes = [node.get_text(" ", strip=True) for node in soup.select("h1, h2, h3, p, li, td, th, span") if node.get_text(" ", strip=True)]
    results: list[str] = []
    for node_text in text_nodes:
        lowered = node_text.lower()
        if any(token in lowered for token in ("price", "pricing", "plan", "month", "year", "free trial", "₹", "rs", "inr")):
            sanitized = cleanse_untrusted_text(node_text, max_length=240)
            if sanitized and sanitized not in results:
                results.append(sanitized)
        if len(results) >= 8:
            break
    return results


def _extract_tagline(soup: BeautifulSoup) -> str | None:
    meta_description = soup.find("meta", attrs={"name": "description"})
    if meta_description and meta_description.get("content"):
        content = cleanse_untrusted_text(str(meta_description.get("content")), max_length=240)
        if content:
            return content
    hero = soup.select_one("h1 + p, h1 + div p, main p")
    if hero:
        content = cleanse_untrusted_text(hero.get_text(" ", strip=True), max_length=240)
        if content:
            return content
    return None


def _extract_cta_targets(soup: BeautifulSoup, base_url: str) -> list[str]:
    ctas: list[str] = []
    for element in soup.select("a[href], button"):
        text = cleanse_untrusted_text(element.get_text(" ", strip=True), max_length=120)
        if not text:
            continue
        lowered = text.lower()
        if any(token in lowered for token in ("book", "apply", "contact", "call", "trial", "demo", "admission", "buy", "shop", "register", "enquire")):
            href = element.get("href")
            if href:
                text = f"{text} -> {urljoin(base_url, str(href).strip())}"
            if text not in ctas:
                ctas.append(text)
        if len(ctas) >= 8:
            break
    return ctas


def _extract_service_list(soup: BeautifulSoup) -> list[str]:
    services: list[str] = []
    for element in soup.select("h2, h3, li"):
        text = cleanse_untrusted_text(element.get_text(" ", strip=True), max_length=180)
        if len(text) < 3:
            continue
        lowered = text.lower()
        if any(token in lowered for token in ("service", "course", "program", "department", "solution", "feature", "product", "care", "clinic", "admission", "consultation")):
            if text not in services:
                services.append(text)
        if len(services) >= 12:
            break
    return services


def _extract_feature_highlights(soup: BeautifulSoup) -> list[str]:
    text_nodes = [node.get_text(" ", strip=True) for node in soup.select("h1, h2, h3, li, p, strong") if node.get_text(" ", strip=True)]
    results: list[str] = []
    for node_text in text_nodes:
        lowered = node_text.lower()
        if any(token in lowered for token in ("ai", "lead", "sales", "chat", "takeover", "billing", "dashboard", "automation", "whatsapp", "support")):
            sanitized = cleanse_untrusted_text(node_text, max_length=220)
            if sanitized and sanitized not in results:
                results.append(sanitized)
        if len(results) >= 10:
            break
    return results


def _build_page_context_block(page_label: str, page_url: str, soup: BeautifulSoup) -> str:
    title = soup.title.string.strip() if soup.title and soup.title.string else page_url
    header_footer = _collect_header_footer_context(soup, page_url)
    body_text = _extract_page_body_text(soup)
    office_address = _extract_office_address(soup)
    pricing_highlights = _extract_pricing_highlights(soup)
    feature_highlights = _extract_feature_highlights(soup)
    tagline = _extract_tagline(soup)
    cta_targets = _extract_cta_targets(soup, page_url)
    service_list = _extract_service_list(soup)
    lines = [
        f"[{page_label.upper()} PAGE]",
        f"URL: {page_url}",
        f"Title: {title}",
    ]
    if tagline:
        lines.append(f"Tagline: {tagline}")
    if office_address:
        lines.append(f"Office Address: {office_address}")
    if header_footer.get("phone_numbers"):
        lines.append(f"Phone Numbers: {', '.join(header_footer['phone_numbers'])}")
    if header_footer.get("support_emails"):
        lines.append(f"Emails: {', '.join(header_footer['support_emails'])}")
    if header_footer.get("social_links"):
        lines.append(f"Social Links: {', '.join(header_footer['social_links'])}")
    if header_footer.get("maps_link"):
        lines.append(f"Maps Link: {header_footer['maps_link']}")
    if service_list:
        lines.append(f"Service List: {' | '.join(service_list)}")
    if feature_highlights:
        lines.append(f"Feature Highlights: {' | '.join(feature_highlights)}")
    if pricing_highlights:
        lines.append(f"Pricing Highlights: {' | '.join(pricing_highlights)}")
    if cta_targets:
        lines.append(f"CTA Targets: {' | '.join(cta_targets)}")
    if header_footer.get("header_footer_text"):
        lines.append(f"Header/Footer Context: {header_footer['header_footer_text']}")
    lines.append(f"Body Context: {body_text}")
    return cleanse_untrusted_text("\n".join(lines), max_length=7000)


async def _fetch_page_context(http_client: httpx.AsyncClient, page_label: str, page_url: str, target_domain: str) -> dict[str, str] | None:
    response = await http_client.get(page_url)
    response.raise_for_status()
    final_url = str(response.url)
    if not _same_domain(final_url, target_domain):
        return None
    soup = BeautifulSoup(response.text, "html.parser")
    _clean_page_for_text(soup)
    page_context = _build_page_context_block(page_label, final_url, soup)
    return {
        "label": page_label,
        "url": final_url,
        "context": page_context,
    }


def _collect_header_footer_context(soup: BeautifulSoup, base_url: str) -> dict[str, object]:
    header_text = " ".join(element.get_text(" ", strip=True) for element in soup.select("header"))
    footer_text = " ".join(element.get_text(" ", strip=True) for element in soup.select("footer"))
    combined = cleanse_untrusted_text(f"{header_text}\n{footer_text}", max_length=6000)
    logo_tag = soup.select_one("header img, .logo img, [class*='logo'] img")
    logo_url = urljoin(base_url, str(logo_tag.get("src")).strip()) if logo_tag and logo_tag.get("src") else None
    return {
        "support_emails": _collect_emails(combined),
        "phone_numbers": _collect_phones(combined),
        "social_links": _collect_social_links(soup, base_url),
        "logo_url": logo_url,
        "maps_link": _find_map_link(soup, base_url),
        "header_footer_text": combined,
    }


def _schema_types(schema_items: list[dict]) -> set[str]:
    found: set[str] = set()
    for item in schema_items:
        item_type = item.get("@type")
        if isinstance(item_type, list):
            found.update(str(value) for value in item_type)
        elif isinstance(item_type, str):
            found.add(item_type)
    return {value.lower() for value in found}


def _detect_category(soup: BeautifulSoup, schema_items: list[dict], og_type: str, body_text: str) -> str:
    types = _schema_types(schema_items)
    lowered = body_text.lower()
    if "product" in types or og_type == "product":
        return "product"
    if "newsarticle" in types or "article" in types or og_type == "article":
        return "news"
    if "hotelroom" in types or "lodgingbusiness" in types or "hotel" in lowered or soup.select_one("form[action*='book'], button, a[href*='book']"):
        if any(token in lowered for token in ("room", "check-in", "check out", "book now", "amenities")):
            return "hotel"
    if "localbusiness" in types or "contact us" in lowered or "office address" in lowered:
        return "local_business"
    if any(token in lowered for token in ("add to cart", "buy now", "sku", "out of stock", "in stock")):
        return "product"
    if any(token in lowered for token in ("published on", "updated on", "author", "breaking news")) and len(lowered.split()) > 120:
        return "news"
    return "generic"


def _find_schema_item(schema_items: list[dict], type_name: str) -> dict | None:
    target = type_name.lower()
    for item in schema_items:
        item_type = item.get("@type")
        values = [item_type] if isinstance(item_type, str) else item_type if isinstance(item_type, list) else []
        if any(str(value).lower() == target for value in values):
            return item
    return None


def _stringify(value: object) -> str | None:
    if isinstance(value, str):
        return value.strip() or None
    if isinstance(value, (int, float)):
        return str(value)
    return None


def _extract_image_urls(soup: BeautifulSoup, base_url: str, limit: int = 4) -> list[str]:
    image_urls: list[str] = []
    for image in soup.find_all("img", src=True):
        src = urljoin(base_url, str(image["src"]).strip())
        if src not in image_urls:
            image_urls.append(src)
        if len(image_urls) >= limit:
            break
    return image_urls


def _extract_product_details(soup: BeautifulSoup, schema_items: list[dict], base_url: str) -> dict[str, object]:
    item = _find_schema_item(schema_items, "Product") or {}
    offer = item.get("offers")
    if isinstance(offer, list) and offer:
        offer = offer[0]
    offer = offer if isinstance(offer, dict) else {}
    title = _stringify(item.get("name")) or _stringify(soup.select_one("h1").get_text(" ", strip=True) if soup.select_one("h1") else None) or "Product"
    description = _stringify(item.get("description")) or cleanse_untrusted_text(" ".join(p.get_text(" ", strip=True) for p in soup.select("main p, article p")[:6]), max_length=1600)
    price = _stringify(offer.get("price")) or _stringify(item.get("price"))
    currency = _stringify(offer.get("priceCurrency"))
    stock = _stringify(offer.get("availability")) or ("In stock" if "in stock" in soup.get_text(" ", strip=True).lower() else None)
    image = item.get("image")
    image_url = image[0] if isinstance(image, list) and image else image if isinstance(image, str) else None
    image_url = urljoin(base_url, image_url) if image_url else (_extract_image_urls(soup, base_url, 1)[0] if _extract_image_urls(soup, base_url, 1) else None)
    return {
        "title": title,
        "price": f"{currency} {price}".strip() if price and currency else price,
        "description": description,
        "image_url": image_url,
        "stock_status": stock,
        "link": base_url,
    }


def _extract_news_details(soup: BeautifulSoup, schema_items: list[dict], base_url: str) -> dict[str, object]:
    item = _find_schema_item(schema_items, "NewsArticle") or _find_schema_item(schema_items, "Article") or {}
    headline = _stringify(item.get("headline")) or _stringify(soup.select_one("h1").get_text(" ", strip=True) if soup.select_one("h1") else None) or "News update"
    author = item.get("author")
    if isinstance(author, dict):
        author = author.get("name")
    publish_date = _stringify(item.get("datePublished")) or _stringify(item.get("dateModified"))
    body = _stringify(item.get("articleBody")) or cleanse_untrusted_text(" ".join(p.get_text(" ", strip=True) for p in soup.select("article p, main p")[:16]), max_length=5000)
    image = item.get("image")
    image_url = image[0] if isinstance(image, list) and image else image if isinstance(image, str) else None
    image_url = urljoin(base_url, image_url) if image_url else (_extract_image_urls(soup, base_url, 1)[0] if _extract_image_urls(soup, base_url, 1) else None)
    return {
        "headline": headline,
        "author": _stringify(author),
        "publish_date": publish_date,
        "article_body": body,
        "featured_image": image_url,
        "link": base_url,
    }


def _extract_hotel_details(soup: BeautifulSoup, schema_items: list[dict], base_url: str) -> dict[str, object]:
    item = _find_schema_item(schema_items, "HotelRoom") or _find_schema_item(schema_items, "LodgingBusiness") or {}
    page_text = soup.get_text(" ", strip=True)
    room_type = _stringify(item.get("name")) or _stringify(soup.select_one("h1").get_text(" ", strip=True) if soup.select_one("h1") else None) or "Room"
    price_match = re.search(r"(?:₹|Rs\.?|INR)\s?[\d,]+", page_text)
    amenities = [li.get_text(" ", strip=True) for li in soup.select("ul li, .amenities li") if len(li.get_text(" ", strip=True)) > 2][:8]
    return {
        "room_type": room_type,
        "price_per_night": price_match.group(0) if price_match else _stringify(item.get("priceRange")),
        "amenities": amenities,
        "gallery_images": _extract_image_urls(soup, base_url, 4),
        "link": base_url,
    }


def _extract_business_details(soup: BeautifulSoup, schema_items: list[dict], base_url: str, header_footer: dict[str, object]) -> dict[str, object]:
    item = _find_schema_item(schema_items, "LocalBusiness") or {}
    address = item.get("address")
    if isinstance(address, dict):
        address = ", ".join(str(value) for value in address.values() if value)
    return {
        "office_address": _stringify(address) or cleanse_untrusted_text(" ".join(element.get_text(" ", strip=True) for element in soup.select("address")[:2]), max_length=500),
        "maps_link": header_footer.get("maps_link"),
        "phone_numbers": header_footer.get("phone_numbers") or _collect_phones(soup.get_text(" ", strip=True)),
        "support_emails": header_footer.get("support_emails") or _collect_emails(soup.get_text(" ", strip=True)),
        "link": base_url,
    }


async def _extract_high_signal_text(raw_text: str) -> str:
    candidate_text = raw_text.strip()
    if not candidate_text:
        return ""
    if openai_client is None:
        return cleanse_untrusted_text(candidate_text, max_length=24000)

    try:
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
    except Exception:  # noqa: BLE001
        return cleanse_untrusted_text(candidate_text, max_length=24000)


def _format_header_footer_block(header_footer: dict[str, object]) -> str:
    lines = ["Global business details:"]
    if header_footer.get("logo_url"):
        lines.append(f"Logo: {header_footer['logo_url']}")
    if header_footer.get("support_emails"):
        lines.append(f"Support Emails: {', '.join(header_footer['support_emails'])}")
    if header_footer.get("phone_numbers"):
        lines.append(f"Phone Numbers: {', '.join(header_footer['phone_numbers'])}")
    if header_footer.get("social_links"):
        lines.append(f"Social Links: {', '.join(header_footer['social_links'])}")
    if header_footer.get("maps_link"):
        lines.append(f"Google Maps: {header_footer['maps_link']}")
    return "\n".join(lines)


async def _build_structured_knowledge(
    category: str,
    soup: BeautifulSoup,
    schema_items: list[dict],
    base_url: str,
    header_footer: dict[str, object],
) -> str:
    if category == "product":
        product = _extract_product_details(soup, schema_items, base_url)
        lines = [
            f"Category: Product",
            f"Product Title: {product['title']}",
            f"Price: {product.get('price') or 'Not listed'}",
            f"Stock Status: {product.get('stock_status') or 'Unknown'}",
            f"Description: {product.get('description') or 'Not available'}",
            f"Main Image: {product.get('image_url') or 'Not available'}",
            f"Buy Link: {product.get('link')}",
            _format_header_footer_block(header_footer),
        ]
        return cleanse_untrusted_text("\n".join(lines), max_length=24000)

    if category == "news":
        news = _extract_news_details(soup, schema_items, base_url)
        lines = [
            "Category: News Article",
            f"Headline: {news['headline']}",
            f"Author: {news.get('author') or 'Unknown'}",
            f"Publish Date: {news.get('publish_date') or 'Unknown'}",
            f"Featured Image: {news.get('featured_image') or 'Not available'}",
            f"Read Link: {news.get('link')}",
            f"Article Body: {news.get('article_body') or 'Not available'}",
            _format_header_footer_block(header_footer),
        ]
        return cleanse_untrusted_text("\n".join(lines), max_length=24000)

    if category == "hotel":
        hotel = _extract_hotel_details(soup, schema_items, base_url)
        lines = [
            "Category: Hotel Room",
            f"Room Type: {hotel['room_type']}",
            f"Price per Night: {hotel.get('price_per_night') or 'Not listed'}",
            f"Amenities: {', '.join(hotel.get('amenities') or []) or 'Not listed'}",
            f"Gallery Images: {', '.join(hotel.get('gallery_images') or []) or 'Not available'}",
            f"Booking Link: {hotel.get('link')}",
            _format_header_footer_block(header_footer),
        ]
        return cleanse_untrusted_text("\n".join(lines), max_length=24000)

    if category == "local_business":
        business = _extract_business_details(soup, schema_items, base_url, header_footer)
        lines = [
            "Category: Local Business",
            f"Office Address: {business.get('office_address') or 'Not available'}",
            f"Google Maps Link: {business.get('maps_link') or 'Not available'}",
            f"Phone Numbers: {', '.join(business.get('phone_numbers') or []) or 'Not available'}",
            f"Support Emails: {', '.join(business.get('support_emails') or []) or 'Not available'}",
            f"Reference Link: {business.get('link')}",
            _format_header_footer_block(header_footer),
        ]
        return cleanse_untrusted_text("\n".join(lines), max_length=24000)

    body = cleanse_untrusted_text(" ".join(element.get_text(" ", strip=True) for element in soup.select("main, article, section, p, li, h1, h2, h3")[:300]), max_length=22000)
    ai_summary = await _extract_high_signal_text(body)
    return cleanse_untrusted_text(
        "\n".join(
            [
                "Category: General Website",
                ai_summary,
                _format_header_footer_block(header_footer),
            ]
        ),
        max_length=24000,
    )


async def scrape_website_to_knowledge(client_id: str, url: str) -> dict:
    target_url = (url or "").strip()
    if not target_url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Provide a valid website URL including http:// or https://.")
    target_domain = _normalize_domain(urlparse(target_url).hostname or "")
    if not target_domain:
        raise HTTPException(status_code=400, detail="Provide a valid website domain.")

    try:
        await asyncio.sleep(2)
        async with httpx.AsyncClient(
            timeout=25.0,
            follow_redirects=True,
            headers={
                "User-Agent": "TrainingAI-Crawler/1.0 (+https://trainingai.in)",
                "Accept-Language": "en-IN,en;q=0.9",
            },
        ) as http_client:
            response = await http_client.get(target_url)
            response.raise_for_status()
            final_url = str(response.url)
            final_domain = _normalize_domain(urlparse(final_url).hostname or "")
            if final_domain != target_domain:
                raise HTTPException(status_code=400, detail="Crawler can only process the exact domain you entered.")

        soup = BeautifulSoup(response.text, "html.parser")
        for tag in soup(["script", "style", "noscript", "iframe", "object"]):
            tag.decompose()

        title = soup.title.string.strip() if soup.title and soup.title.string else target_url
        body_text = cleanse_untrusted_text(soup.get_text(" ", strip=True), max_length=24000)
        if not body_text:
            raise HTTPException(status_code=400, detail="No usable text content was found on that page.")

        schema_items = _extract_json_ld(soup)
        og_type = _extract_meta_og_type(soup)
        category = _detect_category(soup, schema_items, og_type, body_text)
        header_footer = _collect_header_footer_context(soup, final_url)
        structured_text = await _build_structured_knowledge(category, soup, schema_items, final_url, header_footer)
        if not structured_text.strip():
            raise HTTPException(status_code=400, detail="No high-signal business knowledge was found on that page.")

        result = await embed_knowledge(client_id=client_id, text=structured_text, source=final_url, source_type="scrape")
        return {
            "title": title,
            "indexed_chunks": result.get("indexed_chunks", 0),
            "source": final_url,
            "detected_category": category,
            "warning": result.get("warning"),
        }
    except HTTPException:
        raise
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=400, detail="Unable to fetch the website for scraping.") from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail="Unable to process scraped website.") from exc


async def generate_persona_blueprint_from_website(url: str) -> dict[str, str]:
    target_url = (url or "").strip()
    if not target_url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Provide a valid website URL including http:// or https://.")
    target_domain = _normalize_domain(urlparse(target_url).hostname or "")
    if not target_domain:
        raise HTTPException(status_code=400, detail="Provide a valid website domain.")

    async def _run_deep_scan() -> dict[str, str]:
        async with httpx.AsyncClient(
            timeout=12.0,
            follow_redirects=True,
            headers={
                "User-Agent": "TrainingAI-PersonaBuilder/2.0 (+https://trainingai.in)",
                "Accept-Language": "en-IN,en;q=0.9",
            },
        ) as http_client:
            response = await http_client.get(target_url)
            response.raise_for_status()
            final_url = str(response.url)
            final_domain = _normalize_domain(urlparse(final_url).hostname or "")
            if final_domain != target_domain:
                raise HTTPException(status_code=400, detail="Generator can only process the exact domain you entered.")

            soup = BeautifulSoup(response.text, "html.parser")
            _clean_page_for_text(soup)
            title = soup.title.string.strip() if soup.title and soup.title.string else target_url
            body_text = cleanse_untrusted_text(soup.get_text(" ", strip=True), max_length=24000)
            if not body_text:
                raise HTTPException(status_code=400, detail="No usable text content was found on that page.")

            schema_items = _extract_json_ld(soup)
            og_type = _extract_meta_og_type(soup)
            category = _detect_category(soup, schema_items, og_type, body_text)
            primary_header_footer = _collect_header_footer_context(soup, final_url)
            structured_text = await _build_structured_knowledge(category, soup, schema_items, final_url, primary_header_footer)

            candidate_pages = _discover_priority_pages(soup, final_url, final_domain)
            page_contexts: list[dict[str, str]] = []
            for page_label, page_url in candidate_pages:
                try:
                    context = await _fetch_page_context(http_client, page_label, page_url, final_domain)
                except httpx.HTTPError:
                    continue
                if context:
                    page_contexts.append(context)
                if len(page_contexts) >= DEEP_SCAN_PAGE_LIMIT:
                    break

            combined_context = cleanse_untrusted_text(
                "\n\n".join(
                    [
                        f"Website title: {title}",
                        f"Website url: {final_url}",
                        f"Detected category: {category}",
                        structured_text,
                        *[context["context"] for context in page_contexts],
                    ]
                ),
                max_length=32000,
            )
            brand_name = _extract_brand_name(title, final_domain)
            niche = _infer_business_niche(combined_context)
            contact_line = _extract_contact_line(combined_context)
            if openai_client is None:
                fallback_prompt = cleanse_untrusted_text(
                    (
                        f"You are the official assistant of {brand_name}. "
                        f"Act as a {niche['role']}. {niche['sales_focus']} "
                        + (f"Our contact info is {contact_line}. " if contact_line else "If contact details are missing in the scrape, ask the user to leave their phone number for a callback. ")
                        + f"Always end with a CTA like: {niche['cta']}"
                    ),
                    max_length=1600,
                )
                return {
                    "system_prompt": _normalize_bullet_text(fallback_prompt, max_length=4000),
                    "tone": "professional",
                    "guardrails": _normalize_bullet_text(
                        f"{niche['competitor_rule']} Use only website-backed facts. No guessing on prices, fees, stock, policies, or timelines.",
                        max_length=1000,
                    ),
                    "summary": cleanse_untrusted_text(combined_context, max_length=500),
                    "source_url": final_url,
                    "pages_scanned": str(len(page_contexts)),
                    "business_category": niche["category"],
                }

            business_specific_instruction = ""
            if final_domain == "trainingai.in":
                business_specific_instruction = (
                    "This business is TrainingAI.in. The system_prompt must explicitly include this line in natural form: "
                    "'You are the official assistant for TrainingAI.in.' "
                    "It must also mention their AI chatbot solutions for sales/leads and include scraped contact details when available. "
                    "Guardrails must be specific to TrainingAI's business rules, product scope, pricing uncertainty, and contact handoff."
                )

            completion = await openai_client.chat.completions.create(
                model="gpt-4o-mini",
                temperature=0.2,
                response_format={"type": "json_object"},
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "You are an expert AI persona architect. You will receive a deep website scan that includes "
                            "homepage, about, contact, services/products, and terms/privacy style pages plus header/footer context. "
                            "First analyze the scraped content and identify the business category/niche. "
                            "Then create a niche-adapted professional System Prompt, Tone, and Guardrails. "
                            "Use these rules: Doctor/Clinic -> Medical Assistant focused on book appointment and emergency contact. "
                            "School/College/Course -> Educational Counselor focused on admission inquiry and course details. "
                            "SaaS/Tech -> Product Specialist focused on free trial and API documentation. "
                            "Retail/Ecommerce -> Retail Sales Assistant focused on product stock and shipping info. "
                            "Always include: 'Identify as the official assistant of [Scraped Brand Name].' "
                            "Always include: 'If contact details are missing in scrape, ask the user to leave their phone number for a callback.' "
                            "Always end with a call-to-action relevant to the niche such as Book Now, Get Trial, Apply Today, Shop Now, or Contact Us. "
                            "Use the scraped contact details if available. "
                            "Block competitor mentions dynamically based on the niche and enforce a strict no-guessing rule for prices and fees. "
                            "Both system_prompt and guardrails must be returned as clear bullet points using the bullet symbol • at the start of each line. "
                            "Return strict JSON with keys: system_prompt, tone, guardrails, summary, business_category, cta. "
                            "tone must be one of: professional, friendly, humorous. "
                            "system_prompt should be concise but powerful for a website sales/support assistant. "
                            "guardrails must be compact operational safety rules. "
                            "summary should be one short business summary. "
                            f"{business_specific_instruction}"
                        ),
                    },
                    {
                        "role": "user",
                        "content": combined_context,
                    },
                ],
            )
            raw_payload = completion.choices[0].message.content or "{}"
            try:
                parsed = json.loads(raw_payload)
            except json.JSONDecodeError as exc:
                raise HTTPException(status_code=502, detail="Persona generator returned invalid data.") from exc

            generated_prompt = cleanse_untrusted_text(str(parsed.get("system_prompt") or ""), max_length=4000)
            generated_guardrails = cleanse_untrusted_text(str(parsed.get("guardrails") or ""), max_length=1000)
            parsed_category = cleanse_untrusted_text(str(parsed.get("business_category") or niche["category"]), max_length=80) or niche["category"]
            parsed_cta = cleanse_untrusted_text(str(parsed.get("cta") or niche["cta"]), max_length=120) or niche["cta"]
            prompt_prefix = (
                f"You are the official assistant of {brand_name}. "
                f"Act as a {niche['role']}. "
                + (f"Our contact info is {contact_line}. " if contact_line else "If contact details are missing in the scrape, ask the user to leave their phone number for a callback. ")
            )
            prompt_suffix = f" Always end with a niche-relevant CTA such as: {parsed_cta}"
            generated_prompt = cleanse_untrusted_text(
                f"{prompt_prefix}{generated_prompt or niche['sales_focus']}{prompt_suffix}",
                max_length=4000,
            )
            generated_guardrails = cleanse_untrusted_text(
                (
                    f"{niche['competitor_rule']} "
                    "Never guess or invent prices, fees, stock, policies, or timelines. "
                    + (generated_guardrails or "If exact details are missing, say so clearly and ask the visitor for a callback number or direct them to the official team.")
                ),
                max_length=1000,
            )
            generated_prompt = _normalize_bullet_text(generated_prompt, max_length=4000)
            generated_guardrails = _normalize_bullet_text(generated_guardrails, max_length=1000)
            if final_domain == "trainingai.in":
                trainingai_prefix = (
                    "You are the official assistant for TrainingAI.in. "
                    "You must know our specific AI chatbot solutions for sales/leads. "
                    f"Our contact info is {contact_line or 'contact details available on the official website'}. "
                )
                generated_prompt = _normalize_bullet_text(
                    f"{trainingai_prefix}{generated_prompt or 'Guide visitors to the right TrainingAI solution with accurate feature, pricing, and contact guidance.'}",
                    max_length=4000,
                )
                generated_guardrails = _normalize_bullet_text(
                    (
                        generated_guardrails
                        or "Only share TrainingAI.in features, plans, pricing, and contact details that were actually found during the scrape. "
                        "If any pricing, address, or support detail is unclear, say so clearly and route the visitor to the official team."
                    ),
                    max_length=1000,
                )

            return {
                "system_prompt": generated_prompt
                or cleanse_untrusted_text(f"You are the AI assistant for {title}. Help visitors with accurate business guidance.", max_length=4000),
                "tone": str(parsed.get("tone") or "professional").strip().lower() if str(parsed.get("tone") or "").strip().lower() in {"professional", "friendly", "humorous"} else "professional",
                "guardrails": generated_guardrails
                or "Use only website-backed facts. Never invent pricing, policies, delivery dates, or guarantees.",
                "summary": cleanse_untrusted_text(str(parsed.get("summary") or title), max_length=500),
                "source_url": final_url,
                "pages_scanned": str(len(page_contexts)),
                "business_category": parsed_category,
                "cta": parsed_cta,
            }

    try:
        return await asyncio.wait_for(_run_deep_scan(), timeout=DEEP_SCAN_TIMEOUT_SECONDS)
    except HTTPException:
        raise
    except asyncio.TimeoutError as exc:
        raise HTTPException(status_code=408, detail="Deep scan timed out after 30 seconds.") from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=400, detail="Unable to fetch the website for persona generation.") from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail="Unable to generate persona from website.") from exc
