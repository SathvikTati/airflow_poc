"""Serves the configuration UI from inside Airflow's own API server.

Airflow 3 mounts a plugin's FastAPI app onto its API server
(``app.mount(url_prefix, subapp)``), so the UI shares Airflow's port instead of
needing a second container:

    http://localhost:8080/          Airflow
    http://localhost:8080/config    this UI

The mount prefix is decided *here* and handed to the app through the
environment before it is imported, so the app's internal links and this mount
point cannot drift apart.

One wrinkle, worth knowing before someone "simplifies" the middleware away:
a Starlette Mount("/config") only matches paths that start with "/config/", so
the bare "/config" a person types into the address bar does not match it. Airflow
serves its React UI from a catch-all -- @app.get("/{rest_of_path:path}") in
airflow/api_fastapi/core_api/app.py -- which then answers instead, returning
Airflow's SPA on a route its router does not know (a blank page, not a 404, so it
looks like the UI is broken). Because a route *did* match, Starlette's
redirect-slashes never fires. The middleware below runs before routing and sends
"/config" to "/config/".

On Airflow 3.1+ the plugin also contributes an ``external_views`` entry, which
puts a nav item in Airflow's own sidebar and renders this UI inside Airflow's
chrome (the UI serves it in an iframe at /plugin/<url_route>). Because the mount
is same-origin, the browser sends Airflow's own ``_token`` session cookie along,
so admin/app.py signs the visitor in from that -- one login, not two.
"""
from __future__ import annotations

import os
import sys

from airflow.plugins_manager import AirflowPlugin
from starlette.responses import RedirectResponse

PROJECT_ROOT = os.environ.get("ETL_PROJECT_ROOT", "/opt/project")
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

URL_PREFIX = os.environ.get("ETL_UI_PREFIX", "/config").rstrip("/") or "/config"
os.environ["ETL_UI_PREFIX"] = URL_PREFIX

from admin.app import app  # noqa: E402  (after sys.path and ETL_UI_PREFIX)


def _sliders_icon(stroke: str, knob: str) -> str:
    """A data URI: Airflow renders a plugin icon as <img src>, not inline SVG."""
    return (
        "data:image/svg+xml,"
        "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' "
        f"stroke='{stroke}' stroke-width='2' stroke-linecap='round'>"
        "<path d='M4 6h16M4 12h16M4 18h16'/>"
        f"<circle cx='9' cy='6' r='2.5' fill='{knob}'/>"
        f"<circle cx='15' cy='12' r='2.5' fill='{knob}'/>"
        f"<circle cx='9' cy='18' r='2.5' fill='{knob}'/>"
        "</svg>"
    )


class MountSlashRedirect:
    """Send the bare mount path to the mount itself, before routing sees it."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") == "http" and scope.get("path") == URL_PREFIX:
            query = scope.get("query_string", b"").decode() or ""
            target = f"{URL_PREFIX}/" + (f"?{query}" if query else "")
            await RedirectResponse(target, status_code=307)(scope, receive, send)
            return
        await self.app(scope, receive, send)


class ConfigUIPlugin(AirflowPlugin):
    name = "etl_config_ui"
    fastapi_apps = [
        {
            "app": app,
            "url_prefix": URL_PREFIX,
            "name": "ETL Configuration",
        }
    ]
    fastapi_root_middlewares = [
        {"middleware": MountSlashRedirect, "name": "etl_config_ui_slash"},
    ]
    # Airflow 3.1+: a nav item that renders the UI inside Airflow's own chrome.
    # Ignored by older versions, which simply do not collect this attribute.
    external_views = [
        {
            "name": "ETL Configuration",
            "href": f"{URL_PREFIX}/",
            "url_route": "etl-config",
            "destination": "nav",
            "icon": _sliders_icon("%23334155", "%23ffffff"),
            "icon_dark_mode": _sliders_icon("%23cbd5e1", "%230f172a"),
        }
    ]
