from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import Response


def build_orders_router(
    *,
    get_client_by_id,
    get_order_by_id,
    get_business_profile,
    build_order_pdf,
):
    router = APIRouter()

    @router.get("/api/client/orders/{order_id}/invoice/public")
    async def generate_order_invoice_public(order_id: str, client_id: str = Query(...)) -> Response:
        client = await get_client_by_id(client_id)
        if not client:
            raise HTTPException(status_code=404, detail="Client not found.")
        order = await get_order_by_id(client_id, order_id)
        if not order:
            raise HTTPException(status_code=404, detail="Order not found.")
        profile = await get_business_profile(client_id)
        if not profile:
            raise HTTPException(status_code=400, detail="Business profile is not configured.")
        pdf_bytes = build_order_pdf(profile, order)
        return Response(
            content=pdf_bytes,
            media_type="application/pdf",
            headers={"Content-Disposition": f"inline; filename=order-{order_id}.pdf"},
        )

    return router
