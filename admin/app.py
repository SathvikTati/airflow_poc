"""Configuration browser (FastAPI).

Layout is a persistent sidebar tree plus a content pane:

    sidebar                     content
    ├── clients (collapsible)   /client/{c}          manifest + dashboard
    │   └── staging | base      /config/{c}/{d}/{l}  document editor
    ├── templates               /templates           versions + impact
    └── functions               /functions           source + sandbox test

Writes go through Airflow's REST API as the signed-in user, so Airflow's audit
log records who changed what. Roles are Airflow's: a viewer's write returns 403.

Normally served *by Airflow*: plugins/config_ui.py mounts this app onto Airflow's
API server at /config, so one container answers both on port 8080. It also runs
standalone (``uvicorn admin.app:app``) with ETL_UI_PREFIX unset.
"""
from __future__ import annotations

import contextvars
import html
import os
import sys
from typing import Any, Dict, List, Optional

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", "/opt/project"))

import yaml
from fastapi import Depends, FastAPI, Form, HTTPException, Request, status
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from starlette.concurrency import run_in_threadpool

from admin import airflow_api, scaffold
from admin.airflow_api import AirflowError, Session
from config.client import ClientConfig, client_variable_key
from config.models import DatasetConfig
from config.store import (
    VariableConfigStore,
    dump_document,
    template_variable_key,
    variable_key,
)
from config.templates import resolve_document, template_usage
from transform.function_registry import (
    FunctionRegistry,
    function_variable_key,
    validate_function,
)
from utils.logging import get_logger

log = get_logger("admin.app")

app = FastAPI(title="ETL Configuration", docs_url=None, redoc_url=None)
# auto_error=False so the Airflow session cookie gets a chance before we demand
# credentials -- otherwise every embedded request 401s before we look at it.
security = HTTPBasic(auto_error=False)

# Airflow's own UI session, written by its frontend at path "/" (see
# COOKIE_NAME_JWT_TOKEN in airflow.api_fastapi.auth.managers.base_auth_manager).
# Mounted on the same origin, we receive it too.
AIRFLOW_COOKIE = "_token"

# True when this response is being rendered inside Airflow's UI, so page() can
# drop the chrome Airflow already provides. Set per request in current().
_embedded: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "embedded", default=False)
store = VariableConfigStore()
functions = FunctionRegistry()

LAYERS = ("staging", "base")

# Where this app is served from. Empty when it runs standalone on its own port;
# "/config" when mounted into Airflow's API server by plugins/config_ui.py, so
# one container serves both on one port. Set once, applied in page() and
# redirect() rather than at 40 link sites.
UI_PREFIX = os.environ.get("ETL_UI_PREFIX", "").rstrip("/")


# Where *Airflow's* own pages live, relative to this app. Mounted into Airflow
# they are same-origin siblings; standalone they are a separate host.
AIRFLOW_LINK = ("" if UI_PREFIX
                else os.environ.get("ETL_AIRFLOW_PUBLIC_URL",
                                    "http://localhost:8080").rstrip("/"))


def _prefix_links(markup: str) -> str:
    """Resolve links once, centrally, so 40 link sites stay prefix-agnostic.

    Root-relative hrefs get the mount prefix; the %AIRFLOW% sentinel escapes it
    (those point at Airflow, not at this app).
    """
    if UI_PREFIX:
        for attribute in ('href="/', 'action="/'):
            markup = markup.replace(attribute, f'{attribute[:-1]}{UI_PREFIX}/')
    return markup.replace("%AIRFLOW%", AIRFLOW_LINK)


def redirect(path: str, code: int = 303) -> RedirectResponse:
    return RedirectResponse(f"{UI_PREFIX}{path}", code)


async def _session_from_airflow_cookie(request: Request) -> Optional[Session]:
    """Reuse Airflow's own signed-in session, when it sent us one.

    Validation is Airflow's: the same auth manager call its API uses, so an
    expired or forged token is rejected here for the same reason it would be
    there. The token is reused verbatim for our writes, which keeps the audit
    log attributing them to the real user.
    """
    token = request.cookies.get(AIRFLOW_COOKIE)
    if not token:
        return None
    try:
        from airflow.api_fastapi.app import get_auth_manager

        user = await get_auth_manager().get_user_from_token(token)
    except Exception as exc:  # expired, forged, or no auth manager (standalone)
        log.debug("Airflow session cookie unusable: %s: %s",
                  type(exc).__name__, exc)
        return None
    return Session(username=user.get_name(), token=token)


async def current(request: Request,
                  credentials: Optional[HTTPBasicCredentials] =
                  Depends(security)) -> Session:
    """Sign in as Airflow -- this app has no user store of its own.

    Airflow's session cookie first, so a visitor already signed into Airflow is
    not asked again (a Basic prompt inside Airflow's own page would be absurd).
    Basic auth remains for the standalone deployment, curl and scripts.
    """
    _embedded.set(request.headers.get("sec-fetch-dest") == "iframe"
                  or request.query_params.get("embedded") == "1")

    session = await _session_from_airflow_cookie(request)
    if session is not None:
        return session

    if credentials is not None:
        try:
            # In a threadpool: this dependency is async, and the login is a
            # blocking call to the very server running it. Inline, it would
            # stall the event loop and time out against itself.
            session = await run_in_threadpool(
                airflow_api.login, credentials.username, credentials.password)
        except AirflowError as exc:
            raise HTTPException(status_code=503, detail=exc.message)
        if session is not None:
            return session

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Sign in to Airflow first, or send Airflow credentials",
        headers={"WWW-Authenticate": 'Basic realm="ETL Configuration"'})


# ---------------------------------------------------------------------------
# styling -- deliberately light-only for now
# ---------------------------------------------------------------------------
_CSS = """
:root{
  --paper:#f4f6f5; --card:#ffffff; --ink:#14201f; --soft:#41514f; --muted:#6d7c7a;
  --line:#dfe5e4; --line-soft:#eceff0; --accent:#0c6f63; --accent-soft:#e6f1ef;
  --warn:#8a5410; --warn-soft:#fbf1de; --bad:#8f3527; --bad-soft:#fbe7e3;
  --code:#f2f5f4; --sidebar:#fbfcfc;
  --mono:"SFMono-Regular",ui-monospace,Menlo,Consolas,monospace;
}
*{box-sizing:border-box}
html,body{height:100%}
body{margin:0;background:var(--paper);color:var(--ink);
  font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;
  -webkit-font-smoothing:antialiased}
a{color:var(--accent)}

.shell{display:flex;min-height:100vh;align-items:stretch}

/* ---------- sidebar ---------- */
.side{width:288px;flex:0 0 288px;background:var(--sidebar);
  border-right:1px solid var(--line);position:sticky;top:0;height:100vh;
  overflow-y:auto;padding:0 0 2rem}
.brand{padding:1rem 1.1rem .85rem;border-bottom:1px solid var(--line);
  position:sticky;top:0;background:var(--sidebar);z-index:2}
.brand b{display:block;font-size:.95rem;letter-spacing:-.01em}
.brand span{font-size:.74rem;color:var(--muted);font-family:var(--mono)}
.sgroup{padding:.9rem 0 .3rem}
.slabel{display:flex;align-items:center;gap:.4rem;padding:0 1.1rem .4rem;
  font-size:.68rem;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);
  font-weight:600}
.slabel a{margin-left:auto;text-decoration:none;font-size:.95rem;line-height:1;
  color:var(--accent)}
.tree{font-size:.86rem}
.tree details{margin:0}
.tree summary{list-style:none;cursor:pointer;padding:.3rem 1.1rem;display:flex;
  align-items:center;gap:.4rem;color:var(--soft);user-select:none}
.tree summary::-webkit-details-marker{display:none}
.tree summary:hover{background:var(--accent-soft)}
.tree summary .caret{display:inline-block;width:.7rem;color:var(--muted);
  transition:transform .12s ease;font-size:.65rem}
.tree details[open]>summary .caret{transform:rotate(90deg)}
.tree .lvl2 summary{padding-left:2rem;font-size:.82rem;color:var(--muted)}
.tree a.file{display:block;padding:.24rem 1.1rem .24rem 3.1rem;color:var(--soft);
  text-decoration:none;font-family:var(--mono);font-size:.78rem;
  white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.tree a.file:hover{background:var(--accent-soft);color:var(--accent)}
.tree a.file.on{background:var(--accent-soft);color:var(--accent);font-weight:600;
  box-shadow:inset 2px 0 0 var(--accent)}
.tree a.plain{display:block;padding:.3rem 1.1rem;color:var(--soft);
  text-decoration:none;font-size:.85rem}
.tree a.plain:hover{background:var(--accent-soft);color:var(--accent)}
.tree a.plain.on{background:var(--accent-soft);color:var(--accent);font-weight:600;
  box-shadow:inset 2px 0 0 var(--accent)}
.tree .add{padding:.24rem 1.1rem .24rem 3.1rem;font-size:.76rem}
.tree .add a{color:var(--muted);text-decoration:none}
.tree .add a:hover{color:var(--accent)}
.badge{font-family:var(--mono);font-size:.66rem;padding:.02rem .3rem;border-radius:2px;
  background:var(--warn-soft);color:var(--warn);margin-left:.3rem}
.badge.bad{background:var(--bad-soft);color:var(--bad)}

/* ---------- content ---------- */
.main{flex:1;min-width:0;padding:1.6rem 2rem 4rem;max-width:1000px}
.crumb{font-size:.76rem;color:var(--muted);font-family:var(--mono);margin:0 0 .4rem}
h1{font-size:1.5rem;margin:0 0 .3rem;letter-spacing:-.022em}
h1 .sub{color:var(--muted);font-weight:400}
h2{font-size:1rem;margin:2rem 0 .6rem;letter-spacing:-.01em}
p{margin:0 0 .85rem;max-width:72ch}
.lead{color:var(--soft);font-size:.92rem}
code{background:var(--code);padding:.08em .32em;border-radius:3px;
  font-family:var(--mono);font-size:.86em}
pre{background:var(--code);border:1px solid var(--line-soft);padding:.75rem .85rem;
  overflow-x:auto;font-size:.78rem;border-radius:4px;font-family:var(--mono)}
textarea{width:100%;background:var(--card);color:var(--ink);border:1px solid var(--line);
  border-radius:4px;padding:.7rem .8rem;font-family:var(--mono);font-size:.79rem;
  line-height:1.55;resize:vertical}
textarea:focus,input:focus,select:focus{outline:2px solid var(--accent);
  outline-offset:1px;border-color:var(--accent)}
input[type=text],select{background:var(--card);color:var(--ink);padding:.42rem .55rem;
  border:1px solid var(--line);border-radius:4px;font-size:.88rem}
button{background:var(--accent);color:#fff;border:0;border-radius:4px;
  padding:.48rem 1rem;font-size:.87rem;cursor:pointer;font-weight:500}
button:hover{filter:brightness(1.08)}
button.ghost{background:var(--card);color:var(--accent);border:1px solid var(--line)}
button.ghost:hover{background:var(--accent-soft)}
.row{display:flex;gap:.6rem;align-items:center;flex-wrap:wrap;margin:.75rem 0}
.card{background:var(--card);border:1px solid var(--line);border-radius:5px;
  padding:1rem 1.1rem;margin:1rem 0}
.card h2{margin-top:0}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));
  gap:1px;background:var(--line);border:1px solid var(--line);border-radius:5px;
  overflow:hidden;margin:1.1rem 0}
.stats>div{background:var(--card);padding:.75rem .9rem}
.stats dt{font-size:.7rem;letter-spacing:.06em;text-transform:uppercase;
  color:var(--muted);margin:0 0 .2rem}
.stats dd{margin:0;font-size:1.3rem;letter-spacing:-.02em}
.tablewrap{overflow-x:auto;margin:.9rem 0;border:1px solid var(--line);
  border-radius:5px;background:var(--card)}
table{border-collapse:collapse;width:100%;font-size:.86rem}
th,td{text-align:left;padding:.5rem .75rem;border-bottom:1px solid var(--line-soft);
  vertical-align:top}
th{font-size:.69rem;letter-spacing:.07em;text-transform:uppercase;color:var(--muted);
  font-weight:600;background:var(--code)}
tr:last-child td{border-bottom:0}
.note{border:1px solid var(--line);border-left:3px solid var(--accent);
  background:var(--card);padding:.7rem .9rem;border-radius:4px;margin:.9rem 0;
  font-size:.89rem;max-width:72ch}
.note.err{border-left-color:var(--bad);background:var(--bad-soft)}
.note.warn{border-left-color:var(--warn);background:var(--warn-soft)}
.pill{font-family:var(--mono);font-size:.7rem;padding:.1rem .4rem;border-radius:3px;
  background:var(--code);color:var(--soft)}
.pill.ok{background:var(--accent-soft);color:var(--accent)}
.pill.bad{background:var(--bad-soft);color:var(--bad)}
.pill.warn{background:var(--warn-soft);color:var(--warn)}
.muted{color:var(--muted);font-size:.82rem}
label{font-size:.8rem;color:var(--muted);display:block;margin-bottom:.2rem}
"""


# ---------------------------------------------------------------------------
# sidebar
# ---------------------------------------------------------------------------
def _tree(active: str = "") -> str:
    """Collapsible client tree. Uses <details> so it needs no javascript."""
    out: List[str] = ['<div class="sgroup">',
                      '<div class="slabel">Clients'
                      '<a href="/clients/new" title="Add client">＋</a></div>',
                      '<div class="tree">']
    clients = store.clients()
    if not clients:
        out.append('<div class="add"><a href="/clients/new">＋ add a client</a></div>')

    for client in clients:
        broken = ""
        try:
            manifest = store.load_client(client)
            meta = f"{manifest.dag.schedule or 'manual'}"
        except Exception:
            manifest, meta = None, "invalid"
            broken = '<span class="badge bad">broken</span>'
        refs = store.refs(client)
        expand = " open" if active.startswith(f"{client}/") or active == client else ""
        out.append(f'<details{expand}><summary><span class="caret">▶</span>'
                   f'<a class="plain{" on" if active == client else ""}" '
                   f'href="/client/{client}" style="padding:0;flex:1">{html.escape(client)}</a>'
                   f'{broken}<span class="muted" style="font-size:.7rem">{html.escape(meta)}</span>'
                   f'</summary>')
        for layer in LAYERS:
            layer_refs = [r for r in refs if r.endswith(f"/{layer}")]
            layer_open = " open" if active.startswith(f"{client}/") else ""
            out.append(f'<details class="lvl2"{layer_open}><summary>'
                       f'<span class="caret">▶</span>{layer}'
                       f'<span class="muted" style="font-size:.7rem">'
                       f'{len(layer_refs)}</span></summary>')
            for ref in layer_refs:
                _, dataset, _ = store.split_ref(ref)
                document = store.load_raw_ref(ref) or {}
                badge = (f'<span class="badge">{html.escape(document["extends"])}</span>'
                         if document.get("extends") else "")
                on = " on" if active == f"{client}/{dataset}/{layer}" else ""
                out.append(f'<a class="file{on}" '
                           f'href="/config/{client}/{dataset}/{layer}">'
                           f'{html.escape(dataset)}.yaml{badge}</a>')
            out.append(f'<div class="add"><a href="/config/new?client={client}'
                       f'&layer={layer}">＋ add dataset</a></div></details>')
        out.append("</details>")
    out.append("</div></div>")

    templates = store.template_versions()
    out.append('<div class="sgroup"><div class="slabel">Templates'
               '<a href="/templates/new" title="Add template">＋</a></div>'
               '<div class="tree">')
    out.append(f'<a class="plain{" on" if active == "templates" else ""}" '
               f'href="/templates">all templates '
               f'<span class="muted">({len(templates)})</span></a>')
    for name, versions in sorted(templates.items()):
        newest = versions[-1]
        on = " on" if active == f"template/{name}" else ""
        out.append(f'<a class="file{on}" href="/template/{name}/{newest}">'
                   f'{html.escape(name)}<span class="badge">v{newest}</span></a>')
    out.append('</div></div>')

    out.append('<div class="sgroup"><div class="slabel">Functions</div>'
               '<div class="tree">')
    out.append(f'<a class="plain{" on" if active == "functions" else ""}" '
               f'href="/functions">all functions</a>')
    for key in sorted(functions.all()):
        on = " on" if active == f"function/{key}" else ""
        out.append(f'<a class="file{on}" href="/function/{key}">{html.escape(key)}</a>')
    out.append('</div></div>')

    if not _embedded.get():
        out.append('<div class="sgroup"><div class="slabel">Airflow</div>'
                   '<div class="tree">'
                   '<a class="plain" href="%AIRFLOW%/dags">DAGs and runs &#8599;</a>'
                   '<a class="plain" href="%AIRFLOW%/variables">Variables &#8599;</a>'
                   '<a class="plain" href="%AIRFLOW%/events">Audit log &#8599;</a>'
                   '</div></div>')
    return "".join(out)


def page(title: str, body: str, session: Session, active: str = "") -> HTMLResponse:
    # Embedded in Airflow's UI, our own title bar would sit under Airflow's --
    # two headers for one page. Airflow already shows the page and the user.
    brand = "" if _embedded.get() else (
        f'<div class="brand"><b>ETL Configuration</b>'
        f'<span>{html.escape(session.username)} · via Airflow</span></div>')
    markup = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<title>{html.escape(title)} · ETL Configuration</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>{_CSS}</style></head><body><div class="shell">
<aside class="side">
  {brand}{_tree(active)}
</aside>
<main class="main">{body}</main>
</div></body></html>"""
    return HTMLResponse(_prefix_links(markup))


def flash(saved: Optional[str], error: Optional[str]) -> str:
    out = ""
    if saved:
        out += f'<div class="note">{html.escape(saved)}</div>'
    if error:
        out += f'<div class="note err">{html.escape(error)}</div>'
    return out


def _q(value: Any) -> str:
    from urllib.parse import quote

    return quote(str(value)[:500])


# ---------------------------------------------------------------------------
# overview
# ---------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
def index(session: Session = Depends(current), saved: str = None, error: str = None):
    clients = store.clients()
    rows = ""
    for client in clients:
        try:
            manifest = store.load_client(client)
            enabled = len(manifest.enabled_datasets())
            rows += (f"<tr><td><a href='/client/{client}'>{html.escape(client)}</a></td>"
                     f"<td><code>{html.escape(manifest.dag_id)}</code></td>"
                     f"<td>{html.escape(manifest.dag.schedule or 'manual')}</td>"
                     f"<td>{enabled} of {len(manifest.datasets)}</td>"
                     f"<td>{len(manifest.execution_waves())}</td></tr>")
        except Exception as exc:
            rows += (f"<tr><td><a href='/client/{client}'>{html.escape(client)}</a></td>"
                     f"<td colspan=4><span class='pill bad'>invalid manifest</span> "
                     f"{html.escape(str(exc)[:90])}</td></tr>")
    body = f"""<p class="crumb">configs</p><h1>Clients</h1>
<p class="lead">Configuration lives in Airflow Variables. Saving here writes through
Airflow's API, so its audit log records the change against your username.</p>
{flash(saved, error)}
<div class="tablewrap"><table>
<tr><th>client</th><th>dag</th><th>schedule</th><th>datasets</th><th>waves</th></tr>
{rows or "<tr><td colspan=5>No clients yet</td></tr>"}</table></div>
<div class="row"><a href="/clients/new"><button>＋ New client</button></a>
<a href="/templates/new"><button class="ghost">＋ New template</button></a></div>"""
    return page("Clients", body, session, active="")


# ---------------------------------------------------------------------------
# create client
# ---------------------------------------------------------------------------
@app.get("/clients/new", response_class=HTMLResponse)
def new_client_form(session: Session = Depends(current), error: str = None):
    body = f"""<p class="crumb">configs / new</p><h1>New client</h1>
<p class="lead">Creates a manifest with no datasets — valid, and runs nothing until you
add some. A DAG named <code>&lt;client&gt;_etl</code> appears on the next Airflow parse.</p>
{flash(None, error)}
<div class="card"><form method="post" action="/clients/new">
  <div class="row">
    <div><label>Client name</label>
      <input type="text" name="client" placeholder="acme" required></div>
    <div><label>Schedule (blank = manual)</label>
      <input type="text" name="schedule" placeholder="@daily"></div>
  </div>
  <div class="row"><button>Create client</button>
  <span class="muted">letters, digits, underscores and hyphens</span></div>
</form></div>"""
    return page("New client", body, session)


@app.post("/clients/new")
def create_client(client: str = Form(...), schedule: str = Form(""),
                  session: Session = Depends(current)):
    name = client.strip().lower()
    try:
        if name in store.clients():
            raise ValueError(f"client '{name}' already exists")
        document = scaffold.client_manifest(name, schedule.strip() or None)
        ClientConfig.model_validate(document)          # fail before writing
        airflow_api.set_variable(session, client_variable_key(name),
                                 dump_document(document),
                                 description=f"ETL manifest for {name}")
        # Index it so a task can list clients without metadata-DB access.
        store._write_index("etl_client_index", "clients",
                           sorted(set(store.clients()) | {name}))
    except AirflowError as exc:
        return redirect(f"/clients/new?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"/clients/new?error={_q(exc)}")
    return redirect(f"/client/{name}?saved={_q('Client created')}")


# ---------------------------------------------------------------------------
# create dataset document
# ---------------------------------------------------------------------------
@app.get("/config/new", response_class=HTMLResponse)
def new_config_form(client: str, layer: str = "staging",
                    session: Session = Depends(current), error: str = None):
    templates = store.template_versions()
    options = "".join(
        f"<option value='{name}@{versions[-1]}'>{html.escape(name)}@{versions[-1]}</option>"
        for name, versions in sorted(templates.items()))
    layers = "".join(
        f"<option value='{l}'{' selected' if l == layer else ''}>{l}</option>"
        for l in LAYERS)
    body = f"""<p class="crumb">{html.escape(client)} / new dataset</p>
<h1>New dataset <span class="sub">for {html.escape(client)}</span></h1>
<p class="lead">Creates the document and adds it to the client's manifest, so it joins
the DAG on the next parse. Start from a scaffold or from a template.</p>
{flash(None, error)}
<div class="card"><form method="post" action="/config/new">
  <input type="hidden" name="client" value="{html.escape(client)}">
  <div class="row">
    <div><label>Dataset name</label>
      <input type="text" name="dataset" placeholder="orders" required></div>
    <div><label>Layer</label><select name="layer">{layers}</select></div>
    <div><label>Wave (seq_id)</label>
      <input type="text" name="seq_id" value="100" style="width:6rem"></div>
  </div>
  <div class="row">
    <div><label>Start from</label>
      <select name="template"><option value="">— scaffold —</option>{options}</select>
    </div>
  </div>
  <div class="row"><button>Create dataset</button>
  <span class="muted">you can edit everything afterwards</span></div>
</form></div>"""
    return page("New dataset", body, session, active=f"{client}/")


@app.post("/config/new")
def create_config(client: str = Form(...), dataset: str = Form(...),
                  layer: str = Form("staging"), seq_id: str = Form("100"),
                  template: str = Form(""), session: Session = Depends(current)):
    name = dataset.strip().lower()
    back = f"/config/new?client={client}&layer={layer}"
    try:
        if layer not in LAYERS:
            raise ValueError(f"layer must be one of {LAYERS}")
        ref = f"{client}/{name}/{layer}"
        if store.load_raw_ref(ref) is not None:
            raise ValueError(f"{ref} already exists")

        if template:
            template_name, _, version = template.rpartition("@")
            document = store.load_template(template_name, int(version))
            params = list((document.get("template") or {}).get("params") or [])
            payload = scaffold.from_template(client, name, layer, template_name,
                                            int(version), params)
        elif layer == "staging":
            payload = scaffold.staging_document(client, name)
        else:
            payload = scaffold.base_document(client, name)

        # Validate what the engine would run, template resolved and env expanded.
        from config.discovery import expand_env

        if not template:
            DatasetConfig.model_validate(expand_env(payload))

        # Write the document first: a config the manifest does not list is only
        # a warning, whereas a manifest naming a missing config fails the run.
        airflow_api.set_variable(session, variable_key(client, name, layer),
                                 dump_document(payload), description=ref)
        store._write_index("etl_config_index", "configs",
                           sorted(set(store.refs()) | {ref}))

        manifest_raw = store.load_client_raw(client) or scaffold.client_manifest(client)
        listed = {entry["dataset"] for entry in manifest_raw.get("datasets") or []}
        if name not in listed:
            manifest_raw.setdefault("datasets", []).append(
                {"dataset": name, "enabled": True, "seq_id": int(seq_id or 100),
                 "depends_on": []})
            manifest_raw["datasets"].sort(key=lambda entry: entry["dataset"])
            ClientConfig.model_validate(manifest_raw)
            airflow_api.set_variable(session, client_variable_key(client),
                                     dump_document(manifest_raw),
                                     description=f"ETL manifest for {client}")
    except AirflowError as exc:
        return redirect(f"{back}&error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"{back}&error={_q(exc)}")
    return redirect(
        f"/config/{client}/{name}/{layer}?saved={_q('Created — edit it below')}")


# ---------------------------------------------------------------------------
# client page
# ---------------------------------------------------------------------------
@app.get("/client/{client}", response_class=HTMLResponse)
def client_page(client: str, session: Session = Depends(current),
                saved: str = None, error: str = None):
    raw = store.load_client_raw(client)
    if raw is None:
        raise HTTPException(404, f"No manifest for '{client}'")
    try:
        manifest: Optional[ClientConfig] = ClientConfig.model_validate(raw)
    except Exception as exc:
        manifest = None
        error = error or f"Manifest is invalid: {exc}"

    dag_id = manifest.dag_id if manifest else f"{client}_etl"
    stats, runs, dag_error = _dashboard(session, dag_id)

    plan = ""
    if manifest:
        waves = manifest.execution_waves()
        plan = "".join(
            f"<tr><td>{i + 1}</td><td>{', '.join(w)}</td></tr>"
            for i, w in enumerate(waves))
        plan = f"""<h2>Execution plan</h2><div class="tablewrap"><table>
<tr><th>wave</th><th>datasets (run in parallel)</th></tr>{plan}</table></div>"""

    run_rows = "".join(
        f"<tr><td><code>{html.escape(str(r.get('dag_run_id'))[:32])}</code></td>"
        f"<td><span class='pill {_state_class(r.get('state'))}'>"
        f"{html.escape(str(r.get('state')))}</span></td>"
        f"<td>{html.escape(str(r.get('start_date') or '')[:19])}</td>"
        f"<td>{_duration(r)}</td></tr>" for r in runs
    ) or "<tr><td colspan=4>No runs yet</td></tr>"

    body = f"""<p class="crumb">configs / {html.escape(client)}</p>
<h1>{html.escape(client)} <span class="sub">{html.escape(dag_id)}</span></h1>
{flash(saved, error)}
{f'<div class="note warn">{html.escape(dag_error)}</div>' if dag_error else ''}
<div class="stats">
  <div><dt>schedule</dt><dd>{html.escape(manifest.dag.schedule if manifest and manifest.dag.schedule else "manual")}</dd></div>
  <div><dt>datasets</dt><dd>{len(manifest.enabled_datasets()) if manifest else "?"}</dd></div>
  <div><dt>successful runs</dt><dd>{stats['success']}</dd></div>
  <div><dt>failed runs</dt><dd>{stats['failed']}</dd></div>
  <div><dt>avg runtime</dt><dd>{stats['avg']}</dd></div>
</div>
<div class="row">
  <form method="post" action="/client/{client}/trigger">
    <button>Trigger {html.escape(dag_id)}</button></form>
  <a href="/config/new?client={client}&layer=staging">
    <button class="ghost">＋ Add dataset</button></a>
</div>
{plan}
<h2>Recent runs</h2><div class="tablewrap"><table>
<tr><th>run id</th><th>state</th><th>started</th><th>duration</th></tr>
{run_rows}</table></div>
{_dataset_stats_table(client)}
<h2>Manifest</h2>
<p class="lead">DAG-level settings only: schedule, notifications, which datasets run and
in what order. Pipeline details live in the dataset documents.</p>
<form method="post" action="/client/{client}">
  <textarea name="document" rows="18">{html.escape(yaml.safe_dump(raw, sort_keys=False, width=100))}</textarea>
  <div class="row"><button>Save manifest</button>
  <span class="muted">validated before it is stored</span></div>
</form>"""
    return page(client, body, session, active=client)


@app.post("/client/{client}")
def save_client(client: str, document: str = Form(...),
                session: Session = Depends(current)):
    try:
        parsed = yaml.safe_load(document)
        if not isinstance(parsed, dict):
            raise ValueError("the manifest must be a YAML mapping")
        manifest = ClientConfig.model_validate(parsed)
        if manifest.client != client:
            raise ValueError(f"manifest must keep client: {client}")
        manifest.validate_graph()

        stored = {store.split_ref(r)[1] for r in store.refs(client)}
        listed = {e.dataset for e in manifest.datasets}
        missing = sorted(listed - stored)
        if missing:
            raise ValueError(f"no stored configuration for {missing}")
        orphaned = sorted(stored - listed)
        if orphaned:
            raise ValueError(
                f"this manifest omits {orphaned}, which still have stored "
                "configuration. Set `enabled: false` to stop them running, or "
                "delete their configs first.")
        airflow_api.set_variable(session, client_variable_key(client),
                                 dump_document(parsed),
                                 description=f"ETL manifest for {client}")
    except AirflowError as exc:
        return redirect(f"/client/{client}?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"/client/{client}?error={_q(exc)}")
    return redirect(f"/client/{client}?saved={_q('Manifest saved')}")


@app.post("/client/{client}/trigger")
def trigger(client: str, session: Session = Depends(current)):
    try:
        airflow_api.trigger_dag(session, store.load_client(client).dag_id, {})
    except AirflowError as exc:
        return redirect(f"/client/{client}?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"/client/{client}?error={_q(exc)}")
    return redirect(f"/client/{client}?saved={_q('Run triggered')}")


def _state_class(state: Any) -> str:
    return {"success": "ok", "failed": "bad", "running": "warn"}.get(str(state), "")


def _duration(run: Dict[str, Any]) -> str:
    start, end = run.get("start_date"), run.get("end_date")
    if not start or not end:
        return "-"
    from datetime import datetime

    try:
        delta = (datetime.fromisoformat(str(end).replace("Z", "+00:00"))
                 - datetime.fromisoformat(str(start).replace("Z", "+00:00")))
        return f"{delta.total_seconds():.0f}s"
    except ValueError:
        return "-"


def _dashboard(session: Session, dag_id: str):
    """Operational stats from Airflow -- never duplicated into our own tables."""
    stats = {"success": 0, "failed": 0, "avg": "-"}
    try:
        runs = airflow_api.dag_runs(session, dag_id, limit=20)
    except AirflowError as exc:
        return stats, [], exc.message
    durations = []
    for run in runs:
        state = str(run.get("state"))
        if state == "success":
            stats["success"] += 1
        elif state == "failed":
            stats["failed"] += 1
        seconds = _duration(run)
        if seconds != "-":
            durations.append(float(seconds[:-1]))
    if durations:
        stats["avg"] = f"{sum(durations) / len(durations):.0f}s"
    return stats, runs, None


def _dataset_stats_table(client: str) -> str:
    """Data-level detail Airflow cannot know, from the ETL's own audit rows."""
    try:
        from sqlalchemy import text

        from utils.db import etl_engine

        with etl_engine().begin() as conn:
            rows = conn.execute(text(
                "SELECT dataset, "
                "  count(*) FILTER (WHERE staging_status='SUCCESS') AS ok, "
                "  count(*) FILTER (WHERE staging_status='FAILED') AS failed, "
                "  max(records_loaded) AS rows_loaded, max(end_time) AS last_run "
                "FROM audit.run_details WHERE client = :client "
                "GROUP BY dataset ORDER BY dataset"), {"client": client}).fetchall()
    except Exception as exc:
        return (f'<div class="note warn">Audit tables unavailable: '
                f'{html.escape(str(exc)[:150])}</div>')
    if not rows:
        return ""
    body = "".join(
        f"<tr><td>{html.escape(r[0])}</td><td>{r[1]}</td><td>{r[2]}</td>"
        f"<td>{r[3] if r[3] is not None else '-'}</td>"
        f"<td>{html.escape(str(r[4])[:19] if r[4] else '-')}</td></tr>" for r in rows)
    return f"""<h2>Per-dataset history</h2>
<p class="muted">From <code>audit.run_details</code> — row counts and outcomes Airflow
does not track.</p><div class="tablewrap"><table>
<tr><th>dataset</th><th>ok</th><th>failed</th><th>rows</th><th>last run</th></tr>
{body}</table></div>"""


# ---------------------------------------------------------------------------
# dataset documents
# ---------------------------------------------------------------------------
@app.get("/config/{client}/{dataset}/{layer}", response_class=HTMLResponse)
def config_page(client: str, dataset: str, layer: str,
                session: Session = Depends(current),
                saved: str = None, error: str = None):
    ref = f"{client}/{dataset}/{layer}"
    raw = store.load_raw_ref(ref)
    if raw is None:
        raise HTTPException(404, f"No configuration for {ref}")

    resolved_block = ""
    if raw.get("extends"):
        try:
            resolved = resolve_document(store.load_ref(ref), store, [])
            resolved_block = f"""<h2>Resolved document</h2>
<p class="muted">What the engine executes, after
<code>{html.escape(str(raw['extends']))}</code> and your overrides.</p>
<pre>{html.escape(yaml.safe_dump(resolved, sort_keys=False, width=90))}</pre>"""
        except Exception as exc:
            resolved_block = (f'<div class="note err">Cannot resolve: '
                              f'{html.escape(str(exc))}</div>')

    body = f"""<p class="crumb">{html.escape(client)} / {html.escape(layer)}</p>
<h1>{html.escape(dataset)} <span class="sub">{html.escape(layer)}</span></h1>
<p class="muted"><code>{html.escape(variable_key(client, dataset, layer))}</code></p>
{flash(saved, error)}
<form method="post" action="/config/{client}/{dataset}/{layer}">
  <textarea name="document" rows="26">{html.escape(yaml.safe_dump(raw, sort_keys=False, width=100))}</textarea>
  <div class="row"><button>Save</button>
  <span class="muted">validated after template resolution, before it is stored</span></div>
</form>
{resolved_block}
<div class="card"><h2>Delete</h2>
<p class="muted">Removes this document from Airflow and keeps the client manifest
consistent with it.</p>
<a href="/config/{client}/{dataset}/{layer}/delete">
  <button class="ghost">Delete {html.escape(dataset)} / {html.escape(layer)}…</button></a>
</div>"""
    return page(f"{dataset}/{layer}", body, session, active=ref)


@app.post("/config/{client}/{dataset}/{layer}")
def save_config(client: str, dataset: str, layer: str, document: str = Form(...),
                session: Session = Depends(current)):
    target = f"/config/{client}/{dataset}/{layer}"
    try:
        parsed = yaml.safe_load(document)
        if not isinstance(parsed, dict):
            raise ValueError("the document must be a YAML mapping")
        metadata = parsed.get("metadata") or {}
        if (metadata.get("client"), metadata.get("dataset"), metadata.get("layer")) \
                != (client, dataset, layer):
            raise ValueError(
                f"metadata must stay client={client}, dataset={dataset}, layer={layer}")

        from config.discovery import expand_env

        DatasetConfig.model_validate(expand_env(resolve_document(parsed, store, [])))
        airflow_api.set_variable(session, variable_key(client, dataset, layer),
                                 dump_document(parsed),
                                 description=f"{client}/{dataset}/{layer}")
    except AirflowError as exc:
        return redirect(f"{target}?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"{target}?error={_q(exc)}")
    return redirect(f"{target}?saved={_q('Saved and validated')}")


# ---------------------------------------------------------------------------
# delete a dataset document
# ---------------------------------------------------------------------------
@app.get("/config/{client}/{dataset}/{layer}/delete", response_class=HTMLResponse)
def delete_config_form(client: str, dataset: str, layer: str,
                       session: Session = Depends(current), error: str = None):
    present = [l for l in LAYERS
               if store.load_raw_ref(f"{client}/{dataset}/{l}") is not None]
    if layer not in present:
        raise HTTPException(404, f"No {layer} configuration for {client}/{dataset}")

    # Staging is mandatory: discovery rejects a dataset without it, so removing
    # staging means removing the dataset. Base is optional and can go alone.
    whole_dataset = layer == "staging"
    remaining = [l for l in present if l != layer]

    if whole_dataset and remaining:
        consequence = (f"<p><b>Staging cannot be deleted on its own.</b> A dataset "
                       f"without a staging layer is rejected by discovery, so this "
                       f"will delete <b>both layers</b> ({', '.join(present)}) and "
                       f"remove <code>{html.escape(dataset)}</code> from the "
                       f"<code>{html.escape(client)}</code> manifest.</p>")
    elif whole_dataset:
        consequence = (f"<p>This is the only layer, so "
                       f"<code>{html.escape(dataset)}</code> is removed from the "
                       f"<code>{html.escape(client)}</code> manifest too.</p>")
    else:
        consequence = (f"<p>Only the base layer is removed. "
                       f"<code>{html.escape(dataset)}</code> stays in the manifest "
                       f"with <code>layers: [staging]</code>, so its staging load "
                       f"keeps running.</p>")

    targets = present if whole_dataset else [layer]
    keys = "".join(f"<li><code>{html.escape(variable_key(client, dataset, l))}</code></li>"
                   for l in targets)
    body = f"""<p class="crumb">{html.escape(client)} / {html.escape(dataset)} / delete</p>
<h1>Delete {html.escape(dataset)} <span class="sub">{html.escape(layer)}</span></h1>
{flash(None, error)}
<div class="note warn"><b>This cannot be undone from here.</b> The previous value stays
in Airflow's audit log (Browse → Audit Log), and <code>scripts/import_configs.py</code>
can re-seed it from the YAML files if one exists.</div>
<div class="card">
{consequence}
<p>Variables that will be deleted:</p><ul>{keys}</ul>
<form method="post" action="/config/{client}/{dataset}/{layer}/delete">
  <div class="row">
    <button>Delete {"dataset" if whole_dataset else "base layer"}</button>
    <a href="/config/{client}/{dataset}/{layer}"><button class="ghost" type="button">
      Cancel</button></a>
  </div>
</form></div>"""
    return page(f"delete {dataset}", body, session, active=f"{client}/{dataset}/{layer}")


@app.post("/config/{client}/{dataset}/{layer}/delete")
def delete_config(client: str, dataset: str, layer: str,
                  session: Session = Depends(current)):
    back = f"/config/{client}/{dataset}/{layer}/delete"
    try:
        present = [l for l in LAYERS
                   if store.load_raw_ref(f"{client}/{dataset}/{l}") is not None]
        if layer not in present:
            raise ValueError(f"no {layer} configuration for {client}/{dataset}")

        whole_dataset = layer == "staging"
        targets = present if whole_dataset else [layer]

        # Manifest FIRST. A manifest naming a dataset with no stored config fails
        # the client's whole run, whereas a config the manifest does not name is
        # only a warning -- so shrink the manifest before removing documents.
        manifest_raw = store.load_client_raw(client)
        if manifest_raw is not None:
            entries = manifest_raw.get("datasets") or []
            if whole_dataset:
                manifest_raw["datasets"] = [
                    e for e in entries if e.get("dataset") != dataset]
                # Nothing may still depend on a dataset that is going away.
                dependents = [e["dataset"] for e in manifest_raw["datasets"]
                              if dataset in (e.get("depends_on") or [])]
                if dependents:
                    raise ValueError(
                        f"{dependents} depend on '{dataset}'. Remove that dependency "
                        "from the manifest first.")
            else:
                for entry in entries:
                    if entry.get("dataset") == dataset:
                        entry["layers"] = ["staging"]
            ClientConfig.model_validate(manifest_raw)
            airflow_api.set_variable(session, client_variable_key(client),
                                     dump_document(manifest_raw),
                                     description=f"ETL manifest for {client}")

        for target_layer in targets:
            airflow_api.delete_variable(
                session, variable_key(client, dataset, target_layer))

        remaining_refs = [r for r in store.refs()
                          if r not in {f"{client}/{dataset}/{l}" for l in targets}]
        store._write_index("etl_config_index", "configs", sorted(remaining_refs))
    except AirflowError as exc:
        return redirect(f"{back}?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"{back}?error={_q(exc)}")

    what = f"{dataset} ({', '.join(targets)})"
    return redirect(f"/client/{client}?saved={_q(f'Deleted {what}')}")


# ---------------------------------------------------------------------------
# templates
# ---------------------------------------------------------------------------
@app.get("/templates", response_class=HTMLResponse)
def templates_page(session: Session = Depends(current),
                   saved: str = None, error: str = None):
    versions = store.template_versions()
    usage = template_usage(store)
    rows = ""
    for name, available in sorted(versions.items()):
        for version in available:
            label = f"{name}@{version}"
            users = usage.get(label, [])
            followers = usage.get(f"{name}@latest", []) if version == available[-1] else []
            rows += (f"<tr><td><a href='/template/{name}/{version}'>"
                     f"<code>{label}</code></a></td><td>{len(users)}</td>"
                     f"<td>{html.escape(', '.join(users) or '-')}</td>"
                     f"<td>{len(followers)}</td></tr>")
    body = f"""<p class="crumb">templates</p><h1>Templates</h1>
<p class="lead">A dataset pins a version (<code>name@3</code>) so editing a template
cannot silently change it. <code>name@latest</code> opts into following. Check the
pinned count before publishing a new version.</p>
{flash(saved, error)}
<div class="tablewrap"><table><tr><th>template</th><th>pinned users</th>
<th>used by</th><th>followers</th></tr>
{rows or "<tr><td colspan=4>No templates yet</td></tr>"}</table></div>
<div class="row"><a href="/templates/new"><button>＋ New template</button></a></div>"""
    return page("Templates", body, session, active="templates")


@app.get("/templates/new", response_class=HTMLResponse)
def new_template_form(session: Session = Depends(current), error: str = None):
    body = f"""<p class="crumb">templates / new</p><h1>New template</h1>
<p class="lead">Creates version 1 from a skeleton. Parameters are declared in the
<code>template.params</code> list and referenced as <code>{{{{ name }}}}</code> in the
body; an extending dataset supplies them in its <code>with:</code> block.</p>
{flash(None, error)}
<div class="card"><form method="post" action="/templates/new">
  <div class="row"><div><label>Template name</label>
    <input type="text" name="name" placeholder="excel_staging" required></div></div>
  <div class="row"><button>Create template</button>
  <span class="muted">you can edit the whole document next</span></div>
</form></div>"""
    return page("New template", body, session, active="templates")


@app.post("/templates/new")
def create_template(name: str = Form(...), session: Session = Depends(current)):
    key = name.strip().lower()
    try:
        if not key or not key.replace("_", "").isalnum():
            raise ValueError("name must be alphanumeric with underscores")
        if key in store.template_versions():
            raise ValueError(f"template '{key}' already exists — "
                             "open it and use 'Save as v2'")
        document = scaffold.template_document(key)
        airflow_api.set_variable(session, template_variable_key(key, 1),
                                 dump_document(document),
                                 description=f"ETL template {key} v1")
        store._write_index(
            "etl_template_index", "templates",
            [f"{n}__v{v}" for n, vs in {**store.template_versions(),
                                        key: [1]}.items() for v in vs])
    except AirflowError as exc:
        return redirect(f"/templates/new?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"/templates/new?error={_q(exc)}")
    return redirect(f"/template/{key}/1?saved={_q('Template created')}")


@app.get("/template/{name}/{version}", response_class=HTMLResponse)
def template_page(name: str, version: int, session: Session = Depends(current),
                  saved: str = None, error: str = None):
    try:
        document = store.load_template(name, version)
    except KeyError as exc:
        raise HTTPException(404, str(exc))
    users = template_usage(store).get(f"{name}@{version}", [])
    impact = (f'<div class="note warn">{len(users)} workflow(s) are pinned to this '
              f'version: {html.escape(", ".join(users))}. Editing it changes them; '
              'publishing a new version leaves them untouched.</div>' if users else "")
    versions = store.template_versions().get(name, [version])
    others = " ".join(
        f"<a href='/template/{name}/{v}'><span class='pill"
        f"{' ok' if v == version else ''}'>v{v}</span></a>" for v in versions)
    body = f"""<p class="crumb">templates / {html.escape(name)}</p>
<h1>{html.escape(name)} <span class="sub">v{version}</span></h1>
<p>{others}</p>
{flash(saved, error)}{impact}
<form method="post" action="/template/{name}/{version}">
  <textarea name="document" rows="26">{html.escape(yaml.safe_dump(document, sort_keys=False, width=100))}</textarea>
  <div class="row"><button>Save this version</button>
  <button class="ghost" name="as_new" value="1">Save as v{max(versions) + 1}</button>
  <span class="muted">saving as a new version leaves pinned workflows alone</span></div>
</form>"""
    return page(f"{name}@{version}", body, session, active=f"template/{name}")


@app.post("/template/{name}/{version}")
def save_template(name: str, version: int, document: str = Form(...),
                  as_new: str = Form(""), session: Session = Depends(current)):
    versions = store.template_versions().get(name, [version])
    target_version = (max(versions) + 1) if as_new else version
    try:
        parsed = yaml.safe_load(document)
        if not isinstance(parsed, dict):
            raise ValueError("the template must be a YAML mapping")
        if parsed.get("extends"):
            raise ValueError("a template may not extend another template")
        header = parsed.setdefault("template", {})
        header["name"] = name
        header["version"] = target_version
        airflow_api.set_variable(session, template_variable_key(name, target_version),
                                 dump_document(parsed),
                                 description=f"ETL template {name} v{target_version}")
        if target_version not in versions:
            merged = {**store.template_versions(),
                      name: sorted(set(versions) | {target_version})}
            store._write_index("etl_template_index", "templates",
                               [f"{n}__v{v}" for n, vs in merged.items() for v in vs])
    except AirflowError as exc:
        return redirect(f"/template/{name}/{version}?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"/template/{name}/{version}?error={_q(exc)}")
    return redirect(
        f"/template/{name}/{target_version}?saved={_q(f'Saved as v{target_version}')}")


# ---------------------------------------------------------------------------
# functions
# ---------------------------------------------------------------------------
@app.get("/functions", response_class=HTMLResponse)
def functions_page(session: Session = Depends(current),
                   saved: str = None, error: str = None):
    registry = functions.all()
    rows = "".join(
        f"<tr><td><a href='/function/{key}'><code>{html.escape(key)}</code></a></td>"
        f"<td>{html.escape(fn.scope)}</td>"
        f"<td><code>{html.escape(fn.origin)}</code></td></tr>"
        for key, fn in sorted(registry.items())
    ) or "<tr><td colspan=3>No functions defined</td></tr>"
    body = f"""<p class="crumb">functions</p><h1>Transformation functions</h1>
<p class="lead">Referenced from configuration by key only, and executed in an isolated
container — never in the Airflow process. A function here shadows a built-in of the same
name. Name a client-scoped override <code>&lt;client&gt;__&lt;key&gt;</code>.</p>
{flash(saved, error)}
<div class="tablewrap"><table><tr><th>key</th><th>scope</th><th>stored in</th></tr>
{rows}</table></div>
<div class="card"><h2>New function</h2>
<form method="post" action="/functions">
  <div class="row"><div><label>Key</label>
    <input type="text" name="key" placeholder="trim" required></div></div>
  <textarea name="code" rows="8" placeholder="def trim(value):&#10;    return value.strip()"></textarea>
  <div class="row"><button>Create</button>
  <span class="muted">must define a function named exactly like the key</span></div>
</form></div>"""
    return page("Functions", body, session, active="functions")


@app.get("/function/{key}", response_class=HTMLResponse)
def function_page(key: str, session: Session = Depends(current),
                  saved: str = None, error: str = None, result: str = None):
    fn = functions.get(key)
    if fn is None:
        raise HTTPException(404, f"No function '{key}'")
    body = f"""<p class="crumb">functions / {html.escape(key)}</p>
<h1>{html.escape(key)} <span class="sub">{html.escape(fn.scope)}</span></h1>
{flash(saved, error)}
{f'<div class="note"><b>Sandbox result</b><pre>{html.escape(result)}</pre></div>' if result else ''}
<form method="post" action="/functions">
  <input type="hidden" name="key" value="{html.escape(key)}">
  <textarea name="code" rows="14">{html.escape(fn.code)}</textarea>
  <div class="row"><button>Save</button></div>
</form>
<div class="card"><h2>Try it in the sandbox</h2>
<form method="post" action="/function/{html.escape(key)}/test">
  <div class="row"><input type="text" name="sample" placeholder="  sample VALUE  ">
  <button class="ghost">Run</button></div>
</form></div>
<form method="post" action="/function/{html.escape(key)}/delete">
  <div class="row"><button class="ghost">Delete function</button></div>
</form>"""
    return page(key, body, session, active=f"function/{key}")


@app.post("/functions")
def save_function(key: str = Form(...), code: str = Form(...),
                  session: Session = Depends(current)):
    name = key.strip()
    try:
        validate_function(name.split("__")[-1], code)
        airflow_api.set_variable(session, function_variable_key(name), code,
                                 description="ETL transformation function")
        functions.write_index(sorted(set(functions.list_keys())
                                     | {function_variable_key(name)}))
    except AirflowError as exc:
        return redirect(f"/functions?error={_q(exc.message)}")
    except Exception as exc:
        return redirect(f"/functions?error={_q(exc)}")
    return redirect(f"/function/{name}?saved={_q('Saved')}")


@app.post("/function/{key}/delete")
def delete_function(key: str, session: Session = Depends(current)):
    try:
        airflow_api.delete_variable(session, function_variable_key(key))
        functions.write_index([k for k in functions.list_keys()
                               if k != function_variable_key(key)])
    except AirflowError as exc:
        return redirect(f"/functions?error={_q(exc.message)}")
    return redirect(f"/functions?saved={_q(f'Deleted {key}')}")


@app.post("/function/{key}/test")
def test_function(key: str, sample: str = Form(""),
                  session: Session = Depends(current)):
    from transform.sandbox import DockerSandbox

    fn = functions.get(key)
    if fn is None:
        raise HTTPException(404, f"No function '{key}'")
    try:
        values = DockerSandbox().run_chain([key], {key: fn.code}, [sample])
        outcome = f"input:  {sample!r}\noutput: {values[0]!r}"
    except Exception as exc:
        return redirect(f"/function/{key}?error={_q(exc)}")
    return redirect(f"/function/{key}?result={_q(outcome)}")


@app.get("/health")
def health():
    return {"status": "ok", "clients": len(store.clients()),
            "configs": len(store.refs()), "functions": len(functions.all())}
