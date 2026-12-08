"""Pending Rebalances page.

The dashboard shows buy and sell bars. This page keeps the full pending
breakdown, the confirmed net trade, and the latest exchange fills.
"""

import asyncio

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from v4vapp_backend_v2.accounting.sanity_checks import run_all_sanity_checks
from v4vapp_backend_v2.admin.navigation import NavigationManager
from v4vapp_backend_v2.hive_models.pending_transaction_class import PendingTransaction

router = APIRouter()
templates: Jinja2Templates | None = None
nav_manager: NavigationManager | None = None


def set_templates_and_nav(tmpl: Jinja2Templates, nav: NavigationManager) -> None:
    """Set the shared templates and navigation manager."""
    global templates, nav_manager
    templates = tmpl
    nav_manager = nav


@router.get("/", response_class=HTMLResponse)
@router.get("", response_class=HTMLResponse)
async def pending_rebalances_page(request: Request):
    """Full pending buy and sell detail, plus the last exchange fills."""
    if not templates or not nav_manager:
        raise RuntimeError("Templates and navigation not initialized")

    sanity_task = asyncio.create_task(run_all_sanity_checks())
    nav_items = nav_manager.get_navigation_items("/admin/pending-rebalances")
    breadcrumbs = nav_manager.get_breadcrumbs("/admin/pending-rebalances")
    sanity_results = await sanity_task
    return templates.TemplateResponse(
        request,
        "pending_rebalances/index.html.jinja",
        {
            "request": request,
            "title": "Pending Rebalances",
            "nav_items": nav_items,
            "breadcrumbs": breadcrumbs,
            "sanity_results": sanity_results,
            "pending_transactions": await PendingTransaction.list_all_str(),
        },
    )
