"""
Main Admin Application

FastAPI application for V4VApp backend administration.
"""

from contextlib import asynccontextmanager
from pathlib import Path
from timeit import default_timer as timer

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from jinja2 import select_autoescape

from v4vapp_backend_v2 import __version__ as project_version

# cache helper used by admin flush button
from v4vapp_backend_v2.accounting.ledger_cache import invalidate_all_ledger_cache
from v4vapp_backend_v2.accounting.sanity_checks import (
    get_lnd_reachability_summary,
    run_all_sanity_checks,
)
from v4vapp_backend_v2.admin import __version__
from v4vapp_backend_v2.admin.navigation import NavigationManager
from v4vapp_backend_v2.admin.routers import dashboard_api, v4vconfig
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.conversion.exchange_process import (
    exchange_hold_status,
    set_exchange_hold,
)
from v4vapp_backend_v2.database.db_pymongo import DBConn
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.process.exchange_hold import seed_exchange_hold_from_config
from v4vapp_backend_v2.process.hold_release_keepsats import (
    archive_old_hold_release_keepsats_entries,
)
from v4vapp_backend_v2.process.process_pending_hive import resend_pending_custom_jsons
from v4vapp_backend_v2.process.processing_pause import (
    get_processing_pause,
    set_processing_paused,
)


def gateway_closed_flags(config: V4VConfig) -> dict[str, bool]:
    """Hive→Lightning is closed_get_lnd. Lightning→Hive is closed_get_hive."""
    data = config.data
    return {
        "closed_get_lnd": bool(data.closed_get_lnd),
        "closed_get_hive": bool(data.closed_get_hive),
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Access config_filename from app.state
    config_filename = app.state.config_filename
    InternalConfig(config_filename=config_filename)
    _ = V4VConfig()
    db_conn = DBConn()
    await db_conn.setup_database()
    # Restart follows the config file. The switch does not rewrite it.
    await seed_exchange_hold_from_config()
    logger.info("Admin Interface and API started", extra={"notification": False})
    yield


class AdminApp:
    """Main admin application class"""

    def __init__(self, config_filename: str = "devhive.config.yaml"):
        InternalConfig(config_filename=config_filename)
        self.app = FastAPI(
            lifespan=lifespan,
            title="V4VApp Admin Interface",
            description="Administration interface for V4VApp backend services",
            version=__version__,
            docs_url="/admin/docs",
            redoc_url="/admin/redoc",
        )
        logger.info(
            f"Initializing Admin Interface on {InternalConfig().local_machine_name} {self.app.version}",
            extra={"notification": True},
        )

        # Add proxy middleware to trust headers from reverse proxy
        # This allows FastAPI to correctly detect HTTPS when behind nginx proxy
        @self.app.middleware("http")
        async def proxy_middleware(request: Request, call_next):
            # Trust common proxy headers
            if "x-forwarded-proto" in request.headers:
                request.scope["scheme"] = request.headers["x-forwarded-proto"]
            if "x-forwarded-host" in request.headers:
                request.scope["server"] = (request.headers["x-forwarded-host"], None)

            response = await call_next(request)
            return response

        # Store config_filename in app state
        self.app.state.config_filename = config_filename

        # Initialize internal config
        self.config = InternalConfig(config_filename=config_filename)

        # Setup paths
        self.admin_dir = Path(__file__).parent
        self.templates_dir = self.admin_dir / "templates"
        self.static_dir = self.admin_dir / "static"

        # Setup templates and static files
        self.templates = Jinja2Templates(directory=str(self.templates_dir))
        # Starlette's default select_autoescape only treats .html/.xml as HTML.
        # Our templates are named *.html.jinja, so the last suffix is "jinja" and
        # autoescape was OFF — raw user memos with "<AioRpcError...>" then break
        # the balance printout DOM (looks fine with User Memos off).
        self.templates.env.autoescape = select_autoescape(
            enabled_extensions=("html", "htm", "xml", "jinja"),
            default_for_string=True,
        )

        # determine sidebar colour based on configured server account
        # default to the existing light blue used in admin.css
        sidebar_color = "#2563eb"
        favicon_folder = "favicon_prod"
        if getattr(self.config, "server_id", None) == "devser.v4vapp":
            sidebar_color = "#800000"
            favicon_folder = "favicon_dev"
        # expose as globals so all templates can access them
        self.templates.env.globals["sidebar_color"] = sidebar_color
        self.templates.env.globals["favicon_path"] = (
            f"/admin/static/favicon/{favicon_folder}/favicon.ico"
        )
        # also expose manifest path in case templates use it
        self.templates.env.globals["favicon_manifest"] = (
            f"/admin/static/favicon/{favicon_folder}/site.webmanifest"
        )

        # Setup navigation
        self.nav_manager = NavigationManager()

        # Setup routes and middleware
        self._setup_static_files()
        self._setup_routers()
        self._setup_main_routes()

    def _setup_static_files(self):
        """Setup static file serving"""
        self.app.mount("/admin/static", StaticFiles(directory=str(self.static_dir)), name="static")

    def _setup_routers(self):
        """Setup all admin routers"""
        # Set the admin config for the v4vconfig router
        v4vconfig.set_admin_config(self.config)
        v4vconfig.set_templates_and_nav(self.templates, self.nav_manager)

        # V4V Config router
        self.app.include_router(
            v4vconfig.router, prefix="/admin/v4vconfig", tags=["V4V Configuration"]
        )

        # Pending rebalances: full buy/sell detail and recent exchange fills
        from v4vapp_backend_v2.admin.routers import pending_rebalances

        pending_rebalances.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            pending_rebalances.router,
            prefix="/admin/pending-rebalances",
            tags=["Pending Rebalances"],
        )

        # Quote source switches (CoinGecko, Binance, CoinMarketCap, Hive internal market)
        from v4vapp_backend_v2.admin.routers import quote_sources

        quote_sources.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            quote_sources.router, prefix="/admin/quote-sources", tags=["Quote Sources"]
        )

        # Dashboard API router (progressive loading endpoints)
        self.app.include_router(
            dashboard_api.router,
            prefix="/admin/api/dashboard",
            tags=["Dashboard API"],
        )

        # Accounts router
        from v4vapp_backend_v2.admin.routers import accounts

        accounts.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            accounts.router, prefix="/admin/accounts", tags=["Account Balances"]
        )

        # Users router
        from v4vapp_backend_v2.admin.routers import users

        users.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(users.router, prefix="/admin/users", tags=["Users"])

        # Negative balances: customers past the Hive/HBD/sats negative thresholds
        from v4vapp_backend_v2.admin.routers import negative_balances

        negative_balances.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            negative_balances.router,
            prefix="/admin/negative-balances",
            tags=["Negative Balances"],
        )

        # Transaction reports written by an outside system
        from v4vapp_backend_v2.admin.routers import transaction_reports

        transaction_reports.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            transaction_reports.router,
            prefix="/admin/transaction-reports",
            tags=["Transaction Reports"],
        )

        # Financial Reports router
        from v4vapp_backend_v2.admin.routers import financial_reports

        financial_reports.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            financial_reports.router, prefix="/admin/financial-reports", tags=["Financial Reports"]
        )

        # Ledger Entries router
        from v4vapp_backend_v2.admin.routers import ledger_entries

        ledger_entries.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            ledger_entries.router, prefix="/admin/ledger-entries", tags=["Ledger Entries"]
        )

        # Ledger Editor router
        from v4vapp_backend_v2.admin.routers import ledger_editor

        ledger_editor.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            ledger_editor.router, prefix="/admin/ledger-editor", tags=["Ledger Editor"]
        )

        # Replay Hive Deposit (stuck deposit recovery)
        from v4vapp_backend_v2.admin.routers import replay_deposit

        replay_deposit.set_templates_and_nav(self.templates, self.nav_manager)
        self.app.include_router(
            replay_deposit.router,
            prefix="/admin/replay-deposit",
            tags=["Replay Hive Deposit"],
        )

        # Add more routers here as needed
        # self.app.include_router(other_router, prefix="/admin/other", tags=["Other"])

    def _setup_main_routes(self):
        """Setup main admin routes"""

        @self.app.get("/admin", response_class=HTMLResponse)
        @self.app.get("/admin/", response_class=HTMLResponse)
        async def admin_dashboard(request: Request):
            """
            Render the Admin Dashboard page.

            Asynchronous request handler that composes the context required to render the
            "dashboard.html.jinja" template. The handler performs the following high-level steps:

            - Runs sanity checks (via `log_all_sanity_checks`) and includes results in the
                context (failures are logged; notifications suppressed).
            - Loads server and admin configuration from `InternalConfig`.
            - For each highlighted user in the configuration:
                    - Calls `account_hive_balances` inside `run_in_threadpool` (may perform
                        blocking I/O).
                    - Normalizes balance keys to preferred forms ("HIVE", "HBD").
                    - Attempts to coerce balance values to floats using multiple fallbacks:
                            2. Using an `amount` attribute or converting the value's string form
                            3. Parsing the leading numeric token in a string (commas stripped)
                        If coercion fails the numeric value is recorded as None; on retrieval
                        errors the entry for that user is an `{"error": <message>}` dict.
                    - Adds formatted display strings ("HIVE_fmt", "HBD_fmt") using 3 decimal
                        places where possible (falls back to the raw string on formatting error).
            - Retrieves pending transactions via `PendingTransaction.list_all_str()`.
            - If the configured server account is among the highlighted users and its
                balance retrieval succeeded, attempts to verify the "Customer Deposits Hive"
                wallet balances using `one_account_balance` and Decimal comparison with a
                tolerance of 0.001. The verification result is encoded as
                `server_balance_check` with values like:
                    {"status": "match", "icon": "✅"},
                    {"status": "mismatch", "icon": "❌"},
                Verification failures are logged with `extra={"notification": False}`.

            Returned template context includes:
            - request: the incoming Request
            - title: "Admin Dashboard"
            - nav_items: navigation items for the UI
            - hive_balances: mapping of highlighted users to balance info or error dicts
            - pending_transactions: pending transaction list strings
            - sanity_results: results from sanity checks
            - admin_info: dict with keys:
                    - version (str), project_version (must be defined in the surrounding scope),
                    - config_file, server_account, server_balance_check, local_machine_name
            - lnd_info: any LND-related info collected by the admin helper

            - Most exceptions are handled locally; error details are encoded in the returned
                context rather than propagated.
            - Relies on external helpers/objects being present: `log_all_sanity_checks`,
                `run_in_threadpool`, `account_hive_balances`, `InternalConfig`,
                `PendingTransaction`, `AssetAccount`, `one_account_balance`, `Currency`,
                `Decimal`, `logger`, `self.templates`, and `self.nav_manager`.
            - This function is async and returns a TemplateResponse (via
                `self.templates.TemplateResponse`).

            """
            nav_items = self.nav_manager.get_navigation_items()
            server_id = InternalConfig().server_id

            # Return the page shell immediately; dynamic data is
            # fetched by the browser via /admin/api/dashboard/* endpoints.
            return self.templates.TemplateResponse(
                request,
                "dashboard.html.jinja",
                {
                    "request": request,
                    "title": "Admin Dashboard",
                    "nav_items": nav_items,
                    "admin_info": {
                        "admin_version": __version__,
                        "project_version": project_version,
                        "config_file": self.config.config_filename,
                        "server_account": server_id,
                        "local_machine_name": InternalConfig().local_machine_name,
                    },
                },
            )

        @self.app.get("/", response_class=RedirectResponse)
        async def root_redirect():
            """Redirect root to admin"""
            return RedirectResponse(url="/admin", status_code=302)

        @self.app.get("/status")
        @self.app.get("/admin/health")
        async def health_check() -> JSONResponse:
            """Health check endpoint"""
            start = timer()
            sanity_results = await run_all_sanity_checks(cache_failures=True)
            if sanity_results.failed:
                response_status = status.HTTP_202_ACCEPTED
            else:
                response_status = status.HTTP_200_OK

            try:
                pause_state = await get_processing_pause()
            except Exception as exc:
                logger.warning(
                    f"Processing pause flag could not be read for health: {exc}",
                    extra={"notification": False},
                )
                pause_state = {"paused": None, "paused_at": None}

            payload = {
                "status": "FAIL" if sanity_results.failed else "OK",
                "admin_version": __version__,
                "project_version": project_version,
                "config": self.config.config_filename,
                "local_machine_name": InternalConfig().local_machine_name,
                "server_id": InternalConfig().server_id,
                "lnd_reachability": get_lnd_reachability_summary(sanity_results),
                # encode the sanity object into JSON-serializable data
                "sanity_checks": jsonable_encoder(sanity_results.model_dump()),
                "processing_paused": pause_state["paused"],
                "processing_paused_at": pause_state["paused_at"],
                "load_time": timer() - start,
            }
            return JSONResponse(content=payload, status_code=response_status)

        @self.app.get("/admin/api/processing-pause")
        async def get_processing_pause_state() -> JSONResponse:
            """Return the Redis pause flag that db_monitor watches."""
            try:
                return JSONResponse(await get_processing_pause())
            except Exception as exc:
                logger.exception(
                    "Error reading the processing pause flag: %s",
                    exc,
                    extra={"notification": False},
                )
                raise HTTPException(status_code=500, detail=f"Could not read processing pause: {exc}")

        @self.app.post("/admin/api/processing-pause")
        async def set_processing_pause_state(request: Request) -> JSONResponse:
            """Set or clear the pause flag and publish the matching control event."""
            try:
                body = await request.json()
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"Expected JSON: {exc}")
            paused = body.get("paused") if isinstance(body, dict) else None
            if not isinstance(paused, bool):
                raise HTTPException(status_code=400, detail="paused must be true or false")
            try:
                state = await set_processing_paused(paused)
            except Exception as exc:
                logger.exception(
                    "Error updating the processing pause flag: %s",
                    exc,
                    extra={"notification": True},
                )
                raise HTTPException(status_code=500, detail=f"Could not update processing pause: {exc}")
            return JSONResponse({"success": True, **state})

        @self.app.get("/admin/api/exchange-hold")
        async def get_exchange_hold_state(request: Request) -> JSONResponse:
            """Live hold flag. ``preview=1`` also reads the HIVE/BTC and DASH/BTC nets."""
            include_net = request.query_params.get("preview") == "1"
            try:
                return JSONResponse(await exchange_hold_status(include_net=include_net))
            except Exception as exc:
                logger.exception(
                    "Error reading the exchange hold flag: %s",
                    exc,
                    extra={"notification": False},
                )
                raise HTTPException(status_code=500, detail=f"Could not read exchange hold: {exc}")

        @self.app.post("/admin/api/exchange-hold")
        async def set_exchange_hold_state(request: Request) -> JSONResponse:
            """Set the live hold. Releasing it tries the HIVE/BTC and DASH/BTC nets.

            This does not edit the config file. A later restart copies
            ``hold_trades`` again and does not send an order by itself.
            """
            try:
                body = await request.json()
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"Expected JSON: {exc}")
            hold = body.get("hold") if isinstance(body, dict) else None
            if not isinstance(hold, bool):
                raise HTTPException(status_code=400, detail="hold must be true or false")
            try:
                state = await set_exchange_hold(hold)
            except Exception as exc:
                logger.exception(
                    "Error updating the exchange hold flag: %s",
                    exc,
                    extra={"notification": True},
                )
                raise HTTPException(
                    status_code=500, detail=f"Could not update exchange hold: {exc}"
                )
            return JSONResponse({"success": True, **state})

        @self.app.get("/admin/api/gateway-closed")
        async def get_gateway_closed() -> JSONResponse:
            """Return the Hive→Lightning and Lightning→Hive closed flags."""
            try:
                config = V4VConfig()
                config.check()
                return JSONResponse(gateway_closed_flags(config))
            except Exception as exc:
                logger.warning(
                    "Gateway closed flags could not be read: %s",
                    exc,
                    extra={"notification": False},
                )
                raise HTTPException(
                    status_code=500, detail=f"Could not read gateway status: {exc}"
                )

        @self.app.post("/admin/ledger-cache/flush")
        async def flush_ledger_cache() -> JSONResponse:
            """Endpoint used by the admin UI to increment cache generation.

            Returns JSON ``{"success": True, "generation": <int>}`` on success or
            raises an HTTPException on failure.  This allows the sidebar button to
            trigger a cache reset without exposing low-level details.
            """
            try:
                new_gen = await invalidate_all_ledger_cache()
                return JSONResponse({"success": True, "generation": new_gen})
            except Exception as e:
                logger.exception(
                    "Error flushing ledger cache via admin endpoint: %s",
                    e,
                    extra={"notification": True},
                )
                # propagate an error to the client
                raise HTTPException(status_code=500, detail=f"Cache flush failed: {e}")

        @self.app.post("/admin/ledger-entries/archive-old-hold-release")
        async def archive_old_hold_release_entries() -> JSONResponse:
            """Archive old HOLD_KEEPSATS and RELEASE_KEEPSATS entries.

            This endpoint performs the archive process synchronously for entries
            older than 8 days and returns the result after completion.
            """
            try:
                count = await archive_old_hold_release_keepsats_entries(older_than_days=8)
                return JSONResponse(
                    {
                        "success": True,
                        "message": f"Archive process completed, moved {count} entries",
                    }
                )
            except Exception as e:
                logger.exception(
                    "Error running archive endpoint: %s",
                    e,
                    extra={"notification": True},
                )
                raise HTTPException(
                    status_code=500,
                    detail=f"Archive process failed: {e}",
                )

        @self.app.post("/admin/pending/resend-vsc-custom-jsons")
        async def resend_vsc_custom_jsons_endpoint() -> JSONResponse:
            """Re-send all pending VSC custom JSONs."""
            try:
                await resend_pending_custom_jsons(resend_vsc_calls=True)
                return JSONResponse({"success": True})
            except Exception as e:
                logger.exception(
                    "Error resending VSC custom JSONs via admin endpoint: %s",
                    e,
                    extra={"notification": True},
                )
                raise HTTPException(status_code=500, detail=f"Resend VSC custom JSONs failed: {e}")

        @self.app.get("/dev_accounts")
        async def get_dev_accounts() -> list[str]:
            """Endpoint to get list of accounts for development/testing purposes"""
            return InternalConfig().config.development.allowed_hive_accounts


def create_admin_app(config_filename: str = "devhive.config.yaml") -> FastAPI:
    """Factory function to create admin app"""
    admin = AdminApp(config_filename=config_filename)
    return admin.app


# For running directly
if __name__ == "__main__":
    import uvicorn

    app = create_admin_app()
    uvicorn.run(app, host="127.0.0.1", port=8080, reload=True, log_config=None)
