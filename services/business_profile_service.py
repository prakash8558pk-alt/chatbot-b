import json
import logging
import re
from io import BytesIO
from typing import Any
from urllib.request import urlopen

from fastapi import HTTPException
from reportlab.lib.pagesizes import A4
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen import canvas

from config.channel_constants import PRIMARY_CHAT_FIELD, PRIMARY_CHAT_LABEL, PRIMARY_CHAT_MASKED_FIELD
from security import ensure_safe_text_input, sanitize_text
from utils.masking import mask_email, mask_secret, mask_upi_id

logger = logging.getLogger(__name__)

try:
    import bleach
except ImportError:  # pragma: no cover
    bleach = None


def sanitize_business_profile_text(value: str | None, *, field_name: str, max_length: int) -> str | None:
    if value is None:
        return None
    raw = str(value or "")
    cleaned = bleach.clean(raw, tags=[], attributes={}, protocols=[], strip=True) if bleach else re.sub(r"<[^>]+>", " ", raw)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return ensure_safe_text_input(cleaned, field_name=field_name, max_length=max_length)


def sanitize_brand_display_name(value: str | None) -> str | None:
    return sanitize_business_profile_text(value, field_name="Brand display name", max_length=120)


def build_masked_business_profile(profile: dict[str, Any] | None, client_id: str) -> dict[str, Any]:
    legacy_client_id = sanitize_text((profile or {}).get("client_id") or client_id, max_length=100) or ""
    admin_id = sanitize_text((profile or {}).get("admin_id") or client_id or legacy_client_id, max_length=100) or legacy_client_id
    base = dict(profile or {"client_id": legacy_client_id, "admin_id": admin_id})
    if admin_id:
        base["admin_id"] = admin_id
    if legacy_client_id:
        base["legacy_client_id"] = legacy_client_id
        base["client_id"] = legacy_client_id
    base["support_email_masked"] = mask_email(base.get("support_email"))
    base["bank_account_number_masked"] = mask_secret(base.get("bank_account_number"), keep_last=4)
    base["upi_id_masked"] = mask_upi_id(base.get("upi_id"))
    base[PRIMARY_CHAT_MASKED_FIELD] = mask_secret(base.get(PRIMARY_CHAT_FIELD), keep_last=4)
    base["has_qr_image"] = bool(base.get("qr_image_url"))
    base["has_logo_image"] = bool(base.get("logo_image_url"))
    base["has_favicon_image"] = bool(base.get("favicon_image_url"))
    return base


def serialize_business_profile_asset(asset: dict[str, Any]) -> dict[str, Any]:
    asset_type = sanitize_text(asset.get("asset_type"), max_length=40) or "file"
    content_type = sanitize_text(asset.get("content_type"), max_length=100) or "application/octet-stream"
    original_name = sanitize_text(asset.get("original_name"), max_length=255) or "Uploaded file"
    description = sanitize_text(asset.get("description"), max_length=2000) or ""
    return {
        "id": sanitize_text(asset.get("id"), max_length=64) or "",
        "asset_url": sanitize_text(asset.get("asset_url"), max_length=1000) or "",
        "asset_type": asset_type,
        "content_type": content_type,
        "original_name": original_name,
        "description": description,
        "created_at": asset.get("created_at"),
        "is_image": asset_type == "image",
        "is_pdf": content_type == "application/pdf",
    }


def build_business_profile_memory(
    current_admin: dict[str, Any],
    profile: dict[str, Any],
    assets: list[dict[str, Any]] | None = None,
) -> str:
    lines = [f"Business name: {sanitize_text(current_admin.get('business_name'), max_length=200) or 'Business'}"]
    for label, value in (
        ("Owner/admin name", profile.get("admin_name")),
        (PRIMARY_CHAT_LABEL, mask_secret(profile.get(PRIMARY_CHAT_FIELD), keep_last=4)),
        ("Office address", profile.get("office_address")),
        ("Support email", mask_email(profile.get("support_email"))),
        ("Bank account number", mask_secret(profile.get("bank_account_number"), keep_last=4)),
        ("IFSC code", profile.get("ifsc_code")),
        ("Bank name", profile.get("bank_name")),
        ("UPI ID", mask_upi_id(profile.get("upi_id"))),
    ):
        safe_value = sanitize_text(value, max_length=1000)
        if safe_value:
            lines.append(f"{label}: {safe_value}")
    if assets:
        lines.append("Reference files and notes:")
        for asset in assets[:20]:
            safe_name = sanitize_text(asset.get("original_name"), max_length=255) or "Uploaded file"
            safe_description = sanitize_text(asset.get("description"), max_length=1500)
            extracted_text = sanitize_text(asset.get("extracted_text"), max_length=4000)
            asset_type = sanitize_text(asset.get("asset_type"), max_length=40) or "file"
            detail_parts = [f"File: {safe_name}", f"Type: {asset_type}"]
            if safe_description:
                detail_parts.append(f"Description: {safe_description}")
            if extracted_text:
                detail_parts.append(f"Extracted text: {extracted_text}")
            lines.append(" | ".join(detail_parts))
    return "\n".join(lines)


def load_pdf_image(image_url: str) -> ImageReader | None:
    safe_url = sanitize_text(image_url, max_length=1000) or ""
    if not safe_url:
        return None
    try:
        with urlopen(safe_url, timeout=10) as response:  # noqa: S310
            return ImageReader(BytesIO(response.read()))
    except Exception:
        logger.exception("Unable to load PDF image from %s", safe_url)
        return None


def build_quote_pdf(profile: dict[str, Any], lead: dict[str, Any]) -> bytes:
    buffer = BytesIO()
    pdf = canvas.Canvas(buffer, pagesize=A4)
    _, height = A4
    y = height - 48

    pdf.setFont("Helvetica-Bold", 16)
    pdf.drawString(40, y, sanitize_text(profile.get("admin_name") or profile.get("company_name") or "Business", max_length=120))
    y -= 20
    pdf.setFont("Helvetica", 10)
    for line in (
        sanitize_text(profile.get("office_address"), max_length=200),
        sanitize_text(profile.get("support_email"), max_length=120),
        sanitize_text(profile.get(PRIMARY_CHAT_FIELD), max_length=40),
    ):
        if line:
            pdf.drawString(40, y, line)
            y -= 14

    y -= 12
    pdf.setFont("Helvetica-Bold", 14)
    pdf.drawString(40, y, "Quotation")
    y -= 24

    pdf.setFont("Helvetica", 11)
    qr_image_url = sanitize_text(profile.get("qr_image_url"), max_length=1000) or ""
    details = [
        ("Lead Name", lead.get("user_name") or "Unknown"),
        ("Phone", lead.get("user_phone") or "Unknown"),
        ("Service Needed", lead.get("intent_summary") or "Not specified"),
        ("UPI ID", profile.get("upi_id") or "Not configured"),
        ("Bank Account", profile.get("bank_account_number") or "Not configured"),
        ("IFSC", profile.get("ifsc_code") or "Not configured"),
    ]
    for label, value in details:
        pdf.drawString(40, y, f"{label}: {sanitize_text(str(value), max_length=400)}")
        y -= 18

    if qr_image_url:
        qr_image = load_pdf_image(qr_image_url)
        if qr_image is not None:
            if y < 170:
                pdf.showPage()
                y = height - 60
            pdf.setFont("Helvetica-Bold", 11)
            pdf.drawString(40, y, "QR Code")
            y -= 12
            pdf.drawImage(qr_image, 40, y - 120, width=120, height=120, preserveAspectRatio=True, mask="auto")
            y -= 132
        else:
            pdf.drawString(40, y, "QR Code: Available in business profile")
            y -= 18

    pdf.showPage()
    pdf.save()
    return buffer.getvalue()


def build_order_pdf(profile: dict[str, Any], order: dict[str, Any]) -> bytes:
    try:
        details = json.loads(order.get("product_details") or "{}")
    except json.JSONDecodeError:
        details = {}

    buffer = BytesIO()
    pdf = canvas.Canvas(buffer, pagesize=A4)
    _, height = A4
    y = height - 48
    pdf.setFont("Helvetica-Bold", 16)
    pdf.drawString(40, y, sanitize_text(profile.get("admin_name") or profile.get("company_name") or "Business", max_length=120))
    y -= 20
    pdf.setFont("Helvetica", 10)
    for line in (
        sanitize_text(profile.get("office_address"), max_length=200),
        sanitize_text(profile.get("support_email"), max_length=120),
        sanitize_text(profile.get(PRIMARY_CHAT_FIELD), max_length=40),
    ):
        if line:
            pdf.drawString(40, y, line)
            y -= 14
    y -= 12
    pdf.setFont("Helvetica-Bold", 14)
    pdf.drawString(40, y, "Order Confirmation")
    y -= 22
    pdf.setFont("Helvetica", 11)
    qr_image_url = sanitize_text(profile.get("qr_image_url"), max_length=1000) or ""
    for label, value in (
        ("Order ID", order.get("id")),
        ("Customer Name", details.get("customer_name") or "Unknown"),
        ("Customer Phone", details.get("customer_phone") or "Unknown"),
        ("Billing Email", details.get("billing_email") or "Not provided"),
        ("Billing Address", details.get("billing_address") or "Not provided"),
        ("Service / Product", details.get("service_needed") or details.get("request") or "Not specified"),
        ("Amount", order.get("total_amount") or "Pending quote"),
        ("Payment Status", order.get("payment_status") or "Pending"),
        ("UPI ID", profile.get("upi_id") or "Not configured"),
    ):
        pdf.drawString(40, y, f"{label}: {sanitize_text(str(value), max_length=400)}")
        y -= 18

    if qr_image_url:
        qr_image = load_pdf_image(qr_image_url)
        if qr_image is not None:
            if y < 170:
                pdf.showPage()
                y = height - 60
            pdf.setFont("Helvetica-Bold", 11)
            pdf.drawString(40, y, "QR Code")
            y -= 12
            pdf.drawImage(qr_image, 40, y - 120, width=120, height=120, preserveAspectRatio=True, mask="auto")
            y -= 132
        else:
            pdf.drawString(40, y, "QR Code: Available in business profile")
            y -= 18
    pdf.showPage()
    pdf.save()
    return buffer.getvalue()

