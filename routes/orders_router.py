from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import Response


def build_orders_router(
    *,
    get_admin_by_id,
    get_order_by_id,
    get_business_profile,
    build_order_pdf,
):
    router = APIRouter()

    @router.get("/api/admin/orders/{order_id}/invoice/public")
    async def generate_order_invoice_public(order_id: str, admin_id: str | None = Query(default=None), client_id: str | None = Query(default=None)) -> Response:
        resolved_admin_id = str(admin_id or client_id or "").strip()
        if not resolved_admin_id:
            raise HTTPException(status_code=400, detail="Admin ID is required.")
        admin = await get_admin_by_id(resolved_admin_id)
        if not admin:
            raise HTTPException(status_code=404, detail="Admin not found.")
        order = await get_order_by_id(resolved_admin_id, order_id)
        if not order:
            raise HTTPException(status_code=404, detail="Order not found.")
        profile = await get_business_profile(resolved_admin_id)
        if not profile:
            raise HTTPException(status_code=400, detail="Business profile is not configured.")
        pdf_bytes = build_order_pdf(profile, order)
        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={"Content-Disposition": f"inline; filename=order-{order_id}.pdf"},
        )

    return router
