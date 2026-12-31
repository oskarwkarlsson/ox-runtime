defmodule OxRuntime.Gateway.WebUI do
  @moduledoc """
  Zero-dependency, single-page built-in Web Dashboard, Chat UI, and Operator
  Admin/Metrics Console served at `GET /` on the `ox-runtime` HTTP/WebSocket gateway.

  Views:
  - **Overview (Landing Dashboard):** Displays active bots, their capabilities,
    which visible channels each bot participates in, and a directory of all
    visible channels with member chips and latest message previews.
  - **Channels & Direct Chat:** Real-time multi-user, multi-agent streaming chat
    over WebSockets with tool execution badges, clickable `@agent` quick-mentions,
    and inline Approve/Deny cards.
  - **Admin & Metrics (operator-only):** Live LLM token & cost usage, recent
    usage chart, per-provider/model & per-agent rollups, tool/effect telemetry,
    global pending approvals queue, BEAM VM memory/process stats, SQLite/artifact
    storage footprint, lifecycle actions (pause/resume/hibernate/stop), and
    capability denial audit log.

  Security design:
  - Contains zero embedded secrets or server data; clients authenticate via
    their own Bearer token (`Authorization: Bearer` on REST and
    `Sec-WebSocket-Protocol: ox-v0, bearer.<token>` on WebSockets), stored
    only in `sessionStorage`.
  - Strict CSP + `X-Frame-Options: DENY` + `Referrer-Policy: no-referrer`.
  - All dynamic content is rendered strictly via DOM `textContent`
    (never `innerHTML`) to eliminate XSS vectors.
  """

  import Plug.Conn

  @csp "default-src 'self'; base-uri 'none'; form-action 'self'; object-src 'none'; connect-src 'self' ws: wss:; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'"

  @spec serve(Plug.Conn.t()) :: Plug.Conn.t()
  def serve(conn) do
    conn
    |> put_resp_content_type("text/html")
    |> put_resp_header("content-security-policy", @csp)
    |> put_resp_header("x-frame-options", "DENY")
    |> put_resp_header("referrer-policy", "no-referrer")
    |> put_resp_header("cache-control", "no-store")
    |> send_resp(200, html())
    |> halt()
  end

  defp html do
    ~S"""
    <!doctype html>
    <html lang="en">
    <head>
      <meta charset="utf-8" />
      <meta name="viewport" content="width=device-width, initial-scale=1" />
      <title>ox-runtime — Dashboard, Channels &amp; Admin</title>
      <style>
        :root {
          --bg: #0b0e14;
          --panel: #111622;
          --panel-2: #171d2c;
          --panel-3: #1e2639;
          --border: #242d42;
          --text: #e6edf7;
          --muted: #8b98b2;
          --accent: #6c8cff;
          --accent-2: #34d399;
          --purple: #a78bfa;
          --warn: #fbbf24;
          --danger: #f87171;
          --radius: 10px;
          --font: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
          --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
        }
        * { box-sizing: border-box; }
        html, body { height: 100%; margin: 0; background: var(--bg); color: var(--text); font-family: var(--font); font-size: 14px; }
        button, input, select, textarea { font-family: inherit; font-size: 13px; color: var(--text); }
        button { cursor: pointer; border: 1px solid var(--border); background: var(--panel-2); border-radius: 7px; padding: 6px 11px; transition: border-color 0.12s, background 0.12s; }
        button:hover:not(:disabled) { border-color: var(--accent); }
        button:disabled { opacity: 0.45; cursor: not-allowed; }
        button.primary { background: var(--accent); border-color: var(--accent); color: #081022; font-weight: 600; }
        button.primary:hover:not(:disabled) { filter: brightness(1.08); }
        button.danger { background: rgba(248,113,113,0.14); border-color: var(--danger); color: var(--danger); }
        button.warn { background: rgba(251,191,36,0.14); border-color: var(--warn); color: var(--warn); }
        button.ok { background: rgba(52,211,153,0.16); border-color: var(--accent-2); color: var(--accent-2); }
        button.sm { padding: 3px 8px; font-size: 11px; border-radius: 6px; }
        button.ghost { background: transparent; border-color: transparent; color: var(--muted); padding: 4px 8px; }
        button.ghost:hover:not(:disabled) { color: var(--text); background: var(--panel-2); }
        input, select, textarea {
          background: var(--bg); border: 1px solid var(--border); border-radius: 7px; padding: 8px 10px; outline: none;
        }
        input:focus, select:focus, textarea:focus { border-color: var(--accent); }

        #login-view {
          height: 100%; display: flex; align-items: center; justify-content: center; padding: 24px;
        }
        .login-card {
          width: 100%; max-width: 420px; background: var(--panel); border: 1px solid var(--border);
          border-radius: 14px; padding: 28px; box-shadow: 0 20px 50px rgba(0,0,0,0.45);
        }
        .brand { display: flex; align-items: center; gap: 10px; font-weight: 700; font-size: 18px; letter-spacing: -0.02em; }
        .brand-dot { width: 10px; height: 10px; border-radius: 50%; background: linear-gradient(135deg, var(--accent), var(--accent-2)); box-shadow: 0 0 12px var(--accent); }
        .sub { color: var(--muted); margin: 8px 0 18px; line-height: 1.45; }
        .field { display: flex; flex-direction: column; gap: 6px; margin-bottom: 14px; }
        .field label { color: var(--muted); font-size: 12px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; }
        .err-msg { color: var(--danger); font-size: 12px; min-height: 18px; margin-top: 6px; }

        #app { height: 100%; display: none; grid-template-columns: 270px 1fr; }
        aside {
          background: var(--panel); border-right: 1px solid var(--border);
          display: flex; flex-direction: column; overflow: hidden;
        }
        .sidebar-top {
          padding: 14px 16px; border-bottom: 1px solid var(--border);
          display: flex; align-items: center; justify-content: space-between;
        }
        .ws-pill { font-size: 11px; padding: 2px 8px; border-radius: 99px; border: 1px solid var(--border); color: var(--muted); }
        .ws-pill.live { color: var(--accent-2); border-color: rgba(52,211,153,0.4); background: rgba(52,211,153,0.08); }
        .sidebar-scroll { flex: 1; overflow-y: auto; padding: 12px 10px; }
        .section-head {
          display: flex; align-items: center; justify-content: space-between;
          padding: 6px 8px; color: var(--muted); font-size: 11px; font-weight: 700;
          text-transform: uppercase; letter-spacing: 0.06em;
        }
        .nav-item {
          display: flex; align-items: center; justify-content: space-between; gap: 8px;
          width: 100%; text-align: left; background: transparent; border: 1px solid transparent;
          padding: 7px 10px; border-radius: 8px; color: var(--text); margin-bottom: 2px;
        }
        .nav-item:hover { background: var(--panel-2); }
        .nav-item.active { background: rgba(108,140,255,0.16); border-color: rgba(108,140,255,0.45); }
        .nav-left { display: flex; align-items: center; gap: 8px; min-width: 0; }
        .nav-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
        .status-dot { width: 7px; height: 7px; border-radius: 50%; flex-shrink: 0; background: var(--muted); }
        .status-dot.idle, .status-dot.active { background: var(--accent-2); }
        .status-dot.hibernated { background: var(--accent); }
        .status-dot.paused { background: var(--warn); }
        .status-dot.terminated { background: var(--danger); }
        .badge { font-size: 10px; padding: 1px 6px; border-radius: 99px; background: var(--panel-2); color: var(--muted); border: 1px solid var(--border); font-family: var(--mono); }
        .badge.warn { background: rgba(251,191,36,0.16); border-color: rgba(251,191,36,0.45); color: var(--warn); }
        .badge.ok { background: rgba(52,211,153,0.14); border-color: rgba(52,211,153,0.4); color: var(--accent-2); }
        .badge.accent { background: rgba(108,140,255,0.14); border-color: rgba(108,140,255,0.4); color: var(--accent); }
        .badge.danger { background: rgba(248,113,113,0.14); border-color: rgba(248,113,113,0.45); color: var(--danger); }
        .sidebar-footer {
          padding: 10px 14px; border-top: 1px solid var(--border);
          display: flex; align-items: center; justify-content: space-between; gap: 8px;
        }
        .principal-box { min-width: 0; }
        .principal-name { font-weight: 600; font-size: 12px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
        .principal-role { font-size: 11px; color: var(--muted); }

        main { display: flex; flex-direction: column; height: 100%; overflow: hidden; position: relative; }
        .view-pane { display: none; flex-direction: column; height: 100%; overflow: hidden; }
        .view-pane.active { display: flex; }

        .top-bar {
          padding: 14px 22px; border-bottom: 1px solid var(--border); background: var(--panel);
          display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap;
        }
        .top-bar-title { font-size: 17px; font-weight: 700; display: flex; align-items: center; gap: 10px; }
        .top-bar-sub { font-size: 12px; color: var(--muted); margin-top: 2px; }
        .top-bar-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
        .scroll-body { flex: 1; overflow-y: auto; padding: 20px 22px 32px; display: flex; flex-direction: column; gap: 22px; }

        /* KPI grid & Cards */
        .kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 12px; }
        .kpi-card {
          background: var(--panel); border: 1px solid var(--border); border-radius: var(--radius);
          padding: 14px 16px; display: flex; flex-direction: column; gap: 4px;
        }
        .kpi-card.clickable { cursor: pointer; }
        .kpi-card.clickable:hover { border-color: var(--accent); }
        .kpi-label { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--muted); }
        .kpi-value { font-size: 24px; font-weight: 700; letter-spacing: -0.02em; font-family: var(--mono); }
        .kpi-sub { font-size: 11px; color: var(--muted); }

        .section-block-head {
          display: flex; align-items: center; justify-content: space-between; gap: 10px;
          margin-bottom: 10px;
        }
        .section-block-title { font-size: 14px; font-weight: 700; letter-spacing: -0.01em; display: flex; align-items: center; gap: 8px; }

        .card-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(310px, 1fr)); gap: 14px; }
        .entity-card {
          background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
          padding: 16px; display: flex; flex-direction: column; gap: 11px;
          transition: border-color 0.14s, transform 0.14s;
        }
        .entity-card:hover { border-color: rgba(108,140,255,0.55); }
        .card-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 10px; }
        .card-title-row { display: flex; align-items: center; gap: 8px; font-weight: 700; font-size: 15px; min-width: 0; }
        .card-subtitle { font-size: 12px; color: var(--muted); line-height: 1.4; }
        .pill-row { display: flex; flex-wrap: wrap; gap: 5px; align-items: center; }
        .cap-pill {
          font-family: var(--mono); font-size: 10px; padding: 2px 7px; border-radius: 6px;
          background: var(--panel-2); border: 1px solid var(--border); color: var(--muted);
        }
        .cap-pill.gated { border-color: rgba(251,191,36,0.45); color: var(--warn); }
        .ch-link-pill {
          font-size: 11px; padding: 3px 9px; border-radius: 99px;
          background: rgba(108,140,255,0.12); border: 1px solid rgba(108,140,255,0.35); color: var(--accent);
          display: inline-flex; align-items: center; gap: 5px; cursor: pointer;
        }
        .ch-link-pill:hover { background: rgba(108,140,255,0.24); }
        .ch-link-pill .mode { font-size: 10px; color: var(--muted); }
        .preview-box {
          background: var(--bg); border: 1px solid var(--border); border-radius: 8px;
          padding: 8px 10px; font-size: 12px; color: var(--muted); line-height: 1.4;
          display: flex; flex-direction: column; gap: 2px;
        }
        .preview-sender { font-weight: 600; color: var(--text); font-size: 11px; }
        .card-footer {
          margin-top: auto; padding-top: 8px; border-top: 1px solid rgba(36,45,66,0.65);
          display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap;
        }

        /* Admin Tables & Charts */
        .panel-box {
          background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
          padding: 16px; display: flex; flex-direction: column; gap: 12px;
        }
        .panel-box.warn-box { border-color: rgba(251,191,36,0.5); background: rgba(251,191,36,0.04); }
        .two-col { display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; }
        .table-wrap { width: 100%; overflow-x: auto; }
        table { width: 100%; border-collapse: collapse; font-size: 12px; }
        th {
          text-align: left; color: var(--muted); font-size: 11px; font-weight: 700;
          text-transform: uppercase; letter-spacing: 0.04em; padding: 8px 10px;
          border-bottom: 1px solid var(--border); white-space: nowrap;
        }
        td { padding: 8px 10px; border-bottom: 1px solid rgba(36,45,66,0.55); vertical-align: middle; }
        tr:last-child td { border-bottom: none; }
        .mono { font-family: var(--mono); }
        .num { text-align: right; font-family: var(--mono); }

        .spark-chart {
          display: flex; align-items: flex-end; gap: 5px; height: 110px;
          padding: 12px 10px 6px; background: var(--bg); border: 1px solid var(--border);
          border-radius: 9px; overflow-x: auto;
        }
        .spark-col {
          flex: 1; min-width: 12px; max-width: 28px; height: 100%;
          display: flex; flex-direction: column; justify-content: flex-end; align-items: center; gap: 3px;
        }
        .spark-bar {
          width: 100%; border-radius: 4px 4px 1px 1px;
          background: linear-gradient(180deg, var(--accent), var(--accent-2));
          min-height: 4px; transition: filter 0.12s;
        }
        .spark-bar:hover { filter: brightness(1.25); }
        .spark-legend { display: flex; justify-content: space-between; font-size: 11px; color: var(--muted); }

        /* Chat view styles */
        header.chat-header {
          padding: 12px 20px; border-bottom: 1px solid var(--border); background: var(--panel);
          display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap;
        }
        .header-title { font-size: 16px; font-weight: 700; display: flex; align-items: center; gap: 8px; }
        .header-topic { font-size: 12px; color: var(--muted); margin-top: 2px; }
        .members-bar { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
        .member-chip {
          font-size: 11px; padding: 3px 8px; border-radius: 99px;
          background: var(--panel-2); border: 1px solid var(--border); color: var(--text);
          display: inline-flex; align-items: center; gap: 5px;
        }
        .member-chip.agent { border-color: rgba(108,140,255,0.4); background: rgba(108,140,255,0.1); }
        .member-chip .mode { color: var(--muted); font-size: 10px; }

        #messages {
          flex: 1; overflow-y: auto; padding: 18px 22px; display: flex; flex-direction: column; gap: 12px;
        }
        .empty-state {
          margin: auto; text-align: center; color: var(--muted); max-width: 440px; line-height: 1.6;
          padding: 28px 16px;
        }
        .msg {
          display: flex; flex-direction: column; gap: 4px; padding: 10px 14px;
          border-radius: var(--radius); background: var(--panel); border: 1px solid var(--border);
          max-width: 860px;
        }
        .msg.human { border-left: 3px solid var(--accent-2); }
        .msg.agent { border-left: 3px solid var(--accent); background: #121827; }
        .msg.system { border-left: 3px solid var(--warn); background: rgba(251,191,36,0.06); font-size: 12px; color: var(--muted); }
        .msg.streaming { border-style: dashed; border-color: var(--accent); }
        .msg-meta { display: flex; align-items: center; gap: 8px; font-size: 12px; }
        .msg-sender { font-weight: 700; }
        .msg.human .msg-sender { color: var(--accent-2); }
        .msg.agent .msg-sender { color: var(--accent); }
        .msg-time { color: var(--muted); font-size: 11px; }
        .msg-body { white-space: pre-wrap; word-break: break-word; line-height: 1.5; font-size: 14px; }
        .tool-pill {
          align-self: flex-start; font-family: var(--mono); font-size: 11px; color: var(--muted);
          background: var(--panel-2); border: 1px solid var(--border); border-radius: 6px; padding: 4px 9px;
        }
        .approval-card {
          max-width: 780px; background: rgba(251,191,36,0.08); border: 1px solid rgba(251,191,36,0.45);
          border-radius: var(--radius); padding: 12px 14px; display: flex; flex-direction: column; gap: 8px;
        }
        .approval-title { font-weight: 700; color: var(--warn); font-size: 13px; }
        .approval-pre {
          margin: 0; font-family: var(--mono); font-size: 11px; background: var(--bg);
          padding: 8px; border-radius: 6px; overflow-x: auto; max-height: 160px; white-space: pre-wrap;
        }
        .approval-actions { display: flex; gap: 8px; align-items: center; }

        .composer {
          border-top: 1px solid var(--border); background: var(--panel); padding: 12px 20px;
          display: flex; flex-direction: column; gap: 8px;
        }
        .mentions-bar { display: flex; gap: 6px; flex-wrap: wrap; align-items: center; }
        .mention-btn { font-size: 11px; padding: 2px 8px; border-radius: 99px; background: rgba(108,140,255,0.12); border-color: rgba(108,140,255,0.35); color: var(--accent); }
        .composer-row { display: flex; gap: 10px; align-items: flex-end; }
        .composer-row textarea { flex: 1; resize: none; min-height: 42px; max-height: 150px; }

        .modal-backdrop {
          position: fixed; inset: 0; background: rgba(0,0,0,0.65);
          display: none; align-items: center; justify-content: center; padding: 20px; z-index: 40;
        }
        .modal-backdrop.open { display: flex; }
        .modal {
          width: 100%; max-width: 460px; background: var(--panel); border: 1px solid var(--border);
          border-radius: 12px; padding: 20px; box-shadow: 0 24px 60px rgba(0,0,0,0.6);
        }
        .modal h3 { margin: 0 0 14px; font-size: 16px; }
        .modal-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 16px; }
        .checks { display: flex; flex-wrap: wrap; gap: 8px; max-height: 120px; overflow-y: auto; padding: 4px 0; }
        .check-pill { display: inline-flex; align-items: center; gap: 6px; padding: 4px 9px; border: 1px solid var(--border); border-radius: 7px; background: var(--bg); font-size: 12px; }

        .mobile-nav {
          display: none; padding: 8px 12px; border-bottom: 1px solid var(--border); background: var(--panel);
          gap: 6px; align-items: center; flex-wrap: wrap;
        }
        @media (max-width: 820px) {
          #app { grid-template-columns: 1fr; }
          aside { display: none; }
          .mobile-nav { display: flex; }
        }
      </style>
    </head>
    <body>
      <div id="login-view">
        <div class="login-card">
          <div class="brand"><span class="brand-dot"></span> ox-runtime</div>
          <p class="sub">Sign in with your gateway Bearer token (operator or user principal) to view bots, join shared channels, and monitor runtime metrics.</p>
          <form id="login-form">
            <div class="field">
              <label for="token-input">Bearer Token</label>
              <input id="token-input" type="password" placeholder="OX_RUNTIME_API_TOKEN" autocomplete="off" required />
            </div>
            <button class="primary" type="submit" style="width:100%">Connect</button>
            <div id="login-error" class="err-msg"></div>
          </form>
        </div>
      </div>

      <div id="app">
        <aside>
          <div class="sidebar-top">
            <div class="brand" style="font-size:15px"><span class="brand-dot"></span> ox-runtime</div>
            <span id="ws-status" class="ws-pill">connecting</span>
          </div>
          <div class="sidebar-scroll">
            <div class="section-head"><span>Workspace</span></div>
            <button id="nav-overview" class="nav-item active">
              <span class="nav-left"><span>⌂</span><span class="nav-name">Overview</span></span>
            </button>
            <button id="nav-packages" class="nav-item" style="display:none">
              <span class="nav-left"><span>◈</span><span class="nav-name">Packages &amp; Skills</span></span>
              <span id="nav-pkg-badge" class="badge" style="display:none">0</span>
            </button>
            <button id="nav-admin" class="nav-item" style="display:none">
              <span class="nav-left"><span>▤</span><span class="nav-name">Admin &amp; Metrics</span></span>
              <span id="nav-admin-badge" class="badge warn" style="display:none">0</span>
            </button>

            <div class="section-head" style="margin-top:14px">
              <span>Channels</span>
              <button id="btn-new-channel" class="ghost" title="Create channel">+ New</button>
            </div>
            <div id="channels-list"></div>

            <div id="agents-section" style="display:none">
              <div class="section-head" style="margin-top:14px">
                <span>Agents (Direct)</span>
                <button id="btn-new-agent" class="ghost" title="Create agent">+ New</button>
              </div>
              <div id="agents-list"></div>
            </div>
          </div>
          <div class="sidebar-footer">
            <div class="principal-box">
              <div id="principal-name" class="principal-name"></div>
              <div id="principal-role" class="principal-role"></div>
            </div>
            <button id="btn-logout" class="ghost">Sign out</button>
          </div>
        </aside>

        <main>
          <div class="mobile-nav">
            <button id="mnav-overview" class="sm">Overview</button>
            <button id="mnav-packages" class="sm" style="display:none">Packages</button>
            <button id="mnav-admin" class="sm" style="display:none">Admin</button>
            <button id="mnav-logout" class="sm ghost" style="margin-left:auto">Sign out</button>
          </div>

          <!-- VIEW 1: LANDING DASHBOARD (Bots + Their Channels) -->
          <section id="view-overview" class="view-pane active">
            <div class="top-bar">
              <div>
                <div class="top-bar-title">Workspace Overview</div>
                <div class="top-bar-sub">Inspect active sandboxed bots, their capabilities, and shared conversation channels.</div>
              </div>
              <div class="top-bar-actions">
                <input id="overview-filter" type="search" placeholder="Filter bots or channels…" style="width:210px;padding:6px 10px" />
                <button id="ov-btn-new-agent" style="display:none">+ New Bot</button>
                <button id="ov-btn-new-channel" class="primary" style="display:none">+ New Channel</button>
                <button id="ov-btn-refresh">↻ Refresh</button>
              </div>
            </div>
            <div class="scroll-body">
              <div id="overview-kpis" class="kpi-grid"></div>

              <div>
                <div class="section-block-head">
                  <div class="section-block-title">Bots &amp; Their Channels <span id="ov-bots-count" class="badge">0</span></div>
                </div>
                <div id="overview-bots-grid" class="card-grid"></div>
              </div>

              <div>
                <div class="section-block-head">
                  <div class="section-block-title">Channels Directory <span id="ov-channels-count" class="badge">0</span></div>
                </div>
                <div id="overview-channels-grid" class="card-grid"></div>
              </div>
            </div>
          </section>

          <!-- VIEW 2: LIVE CHAT WORKSPACE (Channels & Direct Agents) -->
          <section id="view-chat" class="view-pane">
            <header class="chat-header">
              <div style="display:flex;align-items:center;gap:10px;min-width:0">
                <button id="btn-back-overview" class="ghost sm" title="Back to Overview">← Overview</button>
                <div style="min-width:0">
                  <div id="chat-title" class="header-title">Select a channel or agent</div>
                  <div id="chat-topic" class="header-topic"></div>
                </div>
              </div>
              <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
                <div id="members-bar" class="members-bar"></div>
                <button id="btn-invite" style="display:none">+ Invite</button>
              </div>
            </header>

            <div id="messages">
              <div class="empty-state">
                Pick a <strong>#channel</strong> to chat with multiple people and agents together, or click an <strong>agent</strong> for a direct session.
              </div>
            </div>

            <div class="composer">
              <div id="mentions-bar" class="mentions-bar"></div>
              <div class="composer-row">
                <textarea id="msg-input" rows="1" placeholder="Select a channel or agent to send a message..." disabled></textarea>
                <button id="btn-send" class="primary" disabled>Send</button>
              </div>
            </div>
          </section>

          <!-- VIEW 3: OPERATOR ADMIN & METRICS PANE -->
          <section id="view-admin" class="view-pane">
            <div class="top-bar">
              <div>
                <div class="top-bar-title">Admin &amp; Runtime Metrics <span id="adm-provider-pill" class="badge accent"></span></div>
                <div id="adm-updated" class="top-bar-sub">Operator-only telemetry, token usage, approvals, and actor lifecycle controls.</div>
              </div>
              <div class="top-bar-actions">
                <label class="check-pill" style="cursor:pointer">
                  <input id="adm-autorefresh" type="checkbox" checked />
                  <span>Auto-refresh (5s)</span>
                </label>
                <button id="adm-btn-refresh" class="primary">↻ Refresh</button>
              </div>
            </div>
            <div class="scroll-body">
              <div id="adm-kpis" class="kpi-grid"></div>

              <div id="adm-approvals-box" class="panel-box">
                <div class="section-block-head" style="margin:0">
                  <div class="section-block-title">Pending Approvals Queue <span id="adm-approvals-cnt" class="badge">0</span></div>
                </div>
                <div id="adm-approvals-list"></div>
              </div>

              <div class="panel-box">
                <div class="section-block-head" style="margin:0">
                  <div class="section-block-title">Recent LLM Token Usage (Last 30 Calls)</div>
                  <span id="adm-chart-meta" class="badge">0 calls</span>
                </div>
                <div id="adm-spark-chart" class="spark-chart"></div>
                <div id="adm-spark-legend" class="spark-legend"></div>
              </div>

              <div class="two-col">
                <div class="panel-box">
                  <div class="section-block-title">Usage by Provider &amp; Model</div>
                  <div class="table-wrap" id="adm-models-table"></div>
                </div>
                <div class="panel-box">
                  <div class="section-block-title">Tool &amp; Capability Telemetry</div>
                  <div class="table-wrap" id="adm-effects-table"></div>
                </div>
              </div>

              <div class="panel-box">
                <div class="section-block-head" style="margin:0">
                  <div class="section-block-title">Plugin &amp; Skill Version Telemetry</div>
                  <span class="badge" id="adm-pkgs-meta">0 packages</span>
                </div>
                <div class="table-wrap" id="adm-packages-table"></div>
              </div>

              <div class="panel-box">
                <div class="section-block-head" style="margin:0">
                  <div class="section-block-title">Agents Usage &amp; Lifecycle Controls</div>
                  <span class="badge" id="adm-agents-total">0</span>
                </div>
                <div class="table-wrap" id="adm-agents-table"></div>
              </div>

              <div class="panel-box">
                <div class="section-block-head" style="margin:0">
                  <div class="section-block-title">Recent Security &amp; Capability Denials</div>
                  <span class="badge" id="adm-denials-cnt">0</span>
                </div>
                <div class="table-wrap" id="adm-denials-table"></div>
              </div>
            </div>
          </section>

          <!-- VIEW 4: PACKAGES & SKILLS REGISTRY (OPERATOR ONLY) -->
          <section id="view-packages" class="view-pane">
            <div class="top-bar">
              <div>
                <div class="top-bar-title">Packages &amp; Skills Registry</div>
                <div class="top-bar-sub">Publish immutable skills &amp; tools out-of-band, promote/roll back aliases (stable, canary), and hot-attach versions per bot.</div>
              </div>
              <div class="top-bar-actions">
                <input id="pkg-filter" type="search" placeholder="Filter skills or tools…" style="width:190px;padding:6px 10px" />
                <button id="pkg-btn-attach">+ Attach to Bot</button>
                <button id="pkg-btn-publish" class="primary">+ Publish Package</button>
                <button id="pkg-btn-refresh">↻ Refresh</button>
              </div>
            </div>
            <div class="scroll-body">
              <div id="pkg-status-msg" class="err-msg" style="min-height:0;margin:0"></div>
              <div id="pkg-kpis" class="kpi-grid"></div>

              <div>
                <div class="section-block-head">
                  <div class="section-block-title">Published Skills &amp; Tools <span id="pkg-grid-count" class="badge">0</span></div>
                </div>
                <div id="pkg-grid" class="card-grid"></div>
              </div>

              <div class="panel-box">
                <div class="section-block-head" style="margin:0">
                  <div class="section-block-title">Per-Bot Package Pins</div>
                  <span class="badge" id="pkg-pins-count">0</span>
                </div>
                <div class="table-wrap" id="pkg-pins-table"></div>
              </div>
            </div>
          </section>
        </main>
      </div>

      <!-- Publish Package Modal -->
      <div id="modal-publish-pkg" class="modal-backdrop">
        <div class="modal" style="max-width:560px;max-height:90vh;overflow-y:auto">
          <h3>Publish Immutable Skill or Tool</h3>
          <form id="form-publish-pkg">
            <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
              <div class="field">
                <label for="pub-kind">Kind</label>
                <select id="pub-kind">
                  <option value="skill">skill (SKILL.md instructions)</option>
                  <option value="tool">tool (executable plugin)</option>
                </select>
              </div>
              <div class="field" id="pub-runtime-field" style="display:none">
                <label for="pub-runtime">Tool Runtime</label>
                <select id="pub-runtime">
                  <option value="js">js (ES2023 WASM sandbox)</option>
                  <option value="cpp">cpp (C++23 via ftlc.wasm)</option>
                  <option value="c">c (C23 via ftlc.wasm)</option>
                  <option value="http">http (allowlisted REST API)</option>
                  <option value="wasm">wasm (base64 ox-tool-v0 .wasm)</option>
                </select>
              </div>
            </div>
            <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px">
              <div class="field">
                <label for="pub-name">Name</label>
                <input id="pub-name" placeholder="fx_convert" required />
              </div>
              <div class="field">
                <label for="pub-version">SemVer</label>
                <input id="pub-version" placeholder="1.0.0" value="1.0.0" required />
              </div>
              <div class="field">
                <label for="pub-aliases">Aliases (csv)</label>
                <input id="pub-aliases" placeholder="stable, canary" value="stable" />
              </div>
            </div>
            <div class="field">
              <label for="pub-desc">Description</label>
              <input id="pub-desc" placeholder="Short description shown to LLMs &amp; operators" />
            </div>

            <!-- Skill payload -->
            <div id="pub-skill-fields">
              <div class="field">
                <label for="pub-instructions">SKILL.md Instructions</label>
                <textarea id="pub-instructions" rows="6" placeholder="# Skill Instructions&#10;Write clear procedural steps..."></textarea>
              </div>
            </div>

            <!-- Tool payload -->
            <div id="pub-tool-fields" style="display:none">
              <div class="field">
                <label for="pub-schema">Parameters JSON Schema</label>
                <textarea id="pub-schema" rows="4" class="mono">{"type":"object","properties":{"value":{"type":"number"}},"required":["value"]}</textarea>
              </div>
              <div class="field" id="pub-code-field">
                <label for="pub-code">Source Code</label>
                <textarea id="pub-code" rows="6" class="mono" placeholder="return { doubled: input.value * 2 };"></textarea>
              </div>
              <div class="field" id="pub-wasm-field" style="display:none">
                <label for="pub-wasm-b64">Compiled .wasm (Base64, ox-tool-v0 ABI)</label>
                <textarea id="pub-wasm-b64" rows="4" class="mono" placeholder="AGFzbQE..."></textarea>
              </div>
              <div id="pub-http-fields" style="display:none">
                <div style="display:grid;grid-template-columns:110px 1fr;gap:10px">
                  <div class="field">
                    <label for="pub-http-method">Method</label>
                    <select id="pub-http-method">
                      <option value="GET">GET</option>
                      <option value="POST">POST</option>
                      <option value="PUT">PUT</option>
                      <option value="DELETE">DELETE</option>
                    </select>
                  </div>
                  <div class="field">
                    <label for="pub-http-url">URL Template (static host, {{arg}} in path/query)</label>
                    <input id="pub-http-url" placeholder="https://api.example.com/v1/items/{{id}}" />
                  </div>
                </div>
                <div class="field">
                  <label for="pub-http-auth-env">Optional Host Secret Env (OX_TOOL_SECRET_*)</label>
                  <input id="pub-http-auth-env" placeholder="OX_TOOL_SECRET_MY_API_KEY" />
                </div>
              </div>
            </div>

            <div id="pub-error" class="err-msg"></div>
            <div class="modal-actions">
              <button type="button" data-close="modal-publish-pkg">Cancel</button>
              <button type="submit" class="primary">Publish Version</button>
            </div>
          </form>
        </div>
      </div>

      <!-- Attach / Upgrade Package on Bot Modal -->
      <div id="modal-attach-pkg" class="modal-backdrop">
        <div class="modal">
          <h3>Attach or Upgrade Plugin on Bot</h3>
          <form id="form-attach-pkg">
            <div class="field">
              <label for="att-agent">Bot</label>
              <select id="att-agent" required></select>
            </div>
            <div class="field">
              <label for="att-pkg">Package</label>
              <select id="att-pkg" required></select>
            </div>
            <div class="field">
              <label for="att-version">Version or Alias (e.g. stable, canary, or 1.0.0)</label>
              <select id="att-version" required></select>
            </div>
            <div class="field" id="att-approval-field">
              <label class="check-pill" style="cursor:pointer;width:fit-content">
                <input id="att-approval" type="checkbox" />
                <span>Require operator approval before invoking tool</span>
              </label>
            </div>
            <div id="att-error" class="err-msg"></div>
            <div class="modal-actions">
              <button type="button" data-close="modal-attach-pkg">Cancel</button>
              <button id="att-submit-btn" type="submit" class="primary">Save Pin</button>
            </div>
          </form>
        </div>
      </div>

      <!-- New Channel Modal -->
      <div id="modal-channel" class="modal-backdrop">
        <div class="modal">
          <h3>Create Channel</h3>
          <form id="form-channel">
            <div class="field">
              <label for="ch-name">Channel Name</label>
              <input id="ch-name" placeholder="finops-lake" required />
            </div>
            <div class="field">
              <label for="ch-topic">Topic (optional)</label>
              <input id="ch-topic" placeholder="Shared workspace for analysts &amp; operators" />
            </div>
            <div class="field">
              <label for="ch-vis">Visibility</label>
              <select id="ch-vis">
                <option value="public">Public (any authenticated user can join)</option>
                <option value="private">Private (invited members &amp; operators only)</option>
              </select>
            </div>
            <div class="field">
              <label>Invite Agents</label>
              <div id="ch-agents-checks" class="checks"></div>
            </div>
            <div class="field">
              <label for="ch-trigger">Bot Reply Mode</label>
              <select id="ch-trigger">
                <option value="auto">auto (auto-reply if sole bot, @mention/@all if 2+ bots)</option>
                <option value="always">always (every bot replies to all human messages)</option>
                <option value="mention">mention (reply only on @bot or @all)</option>
              </select>
            </div>
            <div id="ch-error" class="err-msg"></div>
            <div class="modal-actions">
              <button type="button" data-close="modal-channel">Cancel</button>
              <button type="submit" class="primary">Create</button>
            </div>
          </form>
        </div>
      </div>

      <!-- Invite Member Modal -->
      <div id="modal-invite" class="modal-backdrop">
        <div class="modal">
          <h3>Invite to Channel</h3>
          <form id="form-invite">
            <div class="field">
              <label for="inv-member">Agent name/ID or human principal</label>
              <input id="inv-member" placeholder="data-analyst or user:bob" required />
            </div>
            <div class="field">
              <label for="inv-trigger">Agent Trigger Mode</label>
              <select id="inv-trigger">
                <option value="auto">auto (always if sole bot, @mention if 2+ bots)</option>
                <option value="mention">mention (reply only on @agent-name)</option>
                <option value="always">always (reply to every message)</option>
                <option value="muted">muted (observe only)</option>
              </select>
            </div>
            <div id="inv-error" class="err-msg"></div>
            <div class="modal-actions">
              <button type="button" data-close="modal-invite">Cancel</button>
              <button type="submit" class="primary">Invite</button>
            </div>
          </form>
        </div>
      </div>

      <!-- Assign Bot to Channel Modal (from Overview Bot Card) -->
      <div id="modal-assign" class="modal-backdrop">
        <div class="modal">
          <h3 id="assign-title">Add Bot to Channel</h3>
          <form id="form-assign">
            <div class="field">
              <label for="assign-channel">Channel</label>
              <select id="assign-channel" required></select>
            </div>
            <div class="field">
              <label for="assign-trigger">Trigger Mode</label>
              <select id="assign-trigger">
                <option value="auto">auto (always if sole bot, @mention if 2+ bots)</option>
                <option value="mention">mention (reply only on @agent-name)</option>
                <option value="always">always (reply to every message)</option>
                <option value="muted">muted (observe only)</option>
              </select>
            </div>
            <div id="assign-error" class="err-msg"></div>
            <div class="modal-actions">
              <button type="button" data-close="modal-assign">Cancel</button>
              <button type="submit" class="primary">Add to Channel</button>
            </div>
          </form>
        </div>
      </div>

      <!-- New Agent Modal -->
      <div id="modal-agent" class="modal-backdrop">
        <div class="modal">
          <h3>Create Agent</h3>
          <form id="form-agent">
            <div class="field">
              <label for="ag-name">Agent Name</label>
              <input id="ag-name" placeholder="finops-bot" required />
            </div>
            <div class="field">
              <label for="ag-preset">Preset</label>
              <select id="ag-preset">
                <option value="architect">architect (root builder &amp; child spawner)</option>
                <option value="data-analyst">data-analyst (JS/C++23 + DuckDB + S3 + memory)</option>
                <option value="analyst">analyst (JS/C++23 + KV + memory + timers)</option>
                <option value="chat">chat (conversational + memory)</option>
                <option value="researcher">researcher (analyst + HTTPS)</option>
                <option value="aws-operator">aws-operator (analyst + AWS)</option>
              </select>
            </div>
            <div class="field">
              <label for="ag-prompt">System Prompt / Purpose (optional)</label>
              <textarea id="ag-prompt" rows="3" placeholder="Describe what this agent owns..."></textarea>
            </div>
            <div id="ag-error" class="err-msg"></div>
            <div class="modal-actions">
              <button type="button" data-close="modal-agent">Cancel</button>
              <button type="submit" class="primary">Create Agent</button>
            </div>
          </form>
        </div>
      </div>

      <script>
      (() => {
        const state = {
          token: sessionStorage.getItem("ox_token") || "",
          principal: "",
          isOperator: false,
          ws: null,
          reqSeq: 1,
          waiters: new Map(),
          view: "overview", // "overview" | "chat" | "admin" | "packages"
          dashboard: null,
          adminMetrics: null,
          packages: [],
          adminTimer: null,
          channels: [],
          agents: [],
          active: null, // { type: "channel"|"agent", id, name, data }
          selectSeq: 0,
          assignAgentId: null,
          inviteTargetChannelId: null,
          streams: new Map(),
          lastSeq: 0
        };

        const $ = (id) => document.getElementById(id);

        function toBase64Url(str) {
          const bytes = new TextEncoder().encode(str);
          let bin = "";
          for (const b of bytes) bin += String.fromCharCode(b);
          return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
        }

        function api(method, path, body) {
          const opts = {
            method,
            headers: { "Authorization": "Bearer " + state.token }
          };
          if (body !== undefined) {
            opts.headers["Content-Type"] = "application/json";
            opts.body = JSON.stringify(body);
          }
          return fetch(path, opts)
            .then(async (r) => {
              const data = await r.json().catch(() => ({ ok: false, error: "http_" + r.status }));
              return { status: r.status, data };
            })
            .catch(() => ({ status: 0, data: { ok: false, error: "network_error" } }));
        }

        function rejectAllWaiters(reason) {
          for (const [, fn] of state.waiters.entries()) {
            try { fn({ ok: false, error: reason }); } catch (_) {}
          }
          state.waiters.clear();
        }

        function wsSend(frame) {
          return new Promise((resolve, reject) => {
            if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
              return reject(new Error("websocket_disconnected"));
            }
            const reqId = "ui_" + (state.reqSeq++);
            frame.req_id = reqId;
            state.waiters.set(reqId, resolve);
            state.ws.send(JSON.stringify(frame));
            setTimeout(() => {
              if (state.waiters.has(reqId)) {
                state.waiters.delete(reqId);
                reject(new Error("timeout"));
              }
            }, 15000);
          });
        }

        function connectWs() {
          const prev = state.ws;
          state.ws = null;
          if (prev) { try { prev.close(); } catch (_) {} }
          rejectAllWaiters("reconnecting");

          const proto = location.protocol === "https:" ? "wss:" : "ws:";
          let ws;
          try {
            ws = new WebSocket(
              proto + "//" + location.host + "/v0/ws",
              ["ox-v0", "bearer-b64." + toBase64Url(state.token)]
            );
          } catch (_) {
            setWsStatus("ws error", false);
            return;
          }
          state.ws = ws;
          setWsStatus("connecting", false);

          ws.onopen = () => {
            if (state.ws !== ws) return;
            setWsStatus("live", true);
            if (state.view === "chat" && state.active) {
              resubscribeActive();
            }
          };
          ws.onclose = () => {
            if (state.ws !== ws) return;
            state.ws = null;
            rejectAllWaiters("disconnected");
            setWsStatus("reconnecting", false);
            if (state.token) {
              setTimeout(connectWs, 2000);
            }
          };
          ws.onmessage = (ev) => {
            if (state.ws !== ws) return;
            let frame;
            try { frame = JSON.parse(ev.data); } catch (_) { return; }
            if (frame.type === "reply" && frame.req_id && state.waiters.has(frame.req_id)) {
              const fn = state.waiters.get(frame.req_id);
              state.waiters.delete(frame.req_id);
              fn(frame);
              return;
            }
            handleLiveFrame(frame);
          };
        }

        function setWsStatus(text, live) {
          const el = $("ws-status");
          el.textContent = text;
          el.className = "ws-pill" + (live ? " live" : "");
        }

        function fmtNum(n) {
          if (n === null || n === undefined) return "0";
          return Number(n).toLocaleString();
        }

        function fmtBytes(b) {
          const n = Number(b || 0);
          if (n < 1024) return n + " B";
          if (n < 1048576) return (n / 1024).toFixed(1) + " KB";
          if (n < 1073741824) return (n / 1048576).toFixed(1) + " MB";
          return (n / 1073741824).toFixed(2) + " GB";
        }

        function fmtUptime(ms) {
          const secs = Math.floor(Number(ms || 0) / 1000);
          const d = Math.floor(secs / 86400);
          const h = Math.floor((secs % 86400) / 3600);
          const m = Math.floor((secs % 3600) / 60);
          const s = secs % 60;
          if (d > 0) return d + "d " + h + "h";
          if (h > 0) return h + "h " + m + "m";
          if (m > 0) return m + "m " + s + "s";
          return s + "s";
        }

        function fmtUsd(v) {
          const n = Number(v || 0);
          if (n === 0) return "$0.00";
          if (n < 0.01) return "$" + n.toFixed(5);
          return "$" + n.toFixed(4);
        }

        function formatTime(ts) {
          if (!ts) return "";
          try { return new Date(ts).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }); }
          catch (_) { return ""; }
        }

        function formatRelTime(ts) {
          if (!ts) return "";
          const diff = Math.max(0, Date.now() - ts);
          if (diff < 60000) return Math.floor(diff / 1000) + "s ago";
          if (diff < 3600000) return Math.floor(diff / 60000) + "m ago";
          if (diff < 86400000) return Math.floor(diff / 3600000) + "h ago";
          return Math.floor(diff / 86400000) + "d ago";
        }

        function setView(viewName) {
          if ((viewName === "admin" || viewName === "packages") && !state.isOperator) return;
          state.view = viewName;
          $("view-overview").classList.toggle("active", viewName === "overview");
          $("view-chat").classList.toggle("active", viewName === "chat");
          $("view-admin").classList.toggle("active", viewName === "admin");
          $("view-packages").classList.toggle("active", viewName === "packages");
          $("nav-overview").classList.toggle("active", viewName === "overview");
          $("nav-packages").classList.toggle("active", viewName === "packages");
          $("nav-admin").classList.toggle("active", viewName === "admin");
          renderSidebar();
          manageAdminPolling();
          if (viewName === "overview") refreshDashboard();
          if (viewName === "packages") refreshPackages();
          if (viewName === "admin") refreshAdminMetrics();
        }

        function manageAdminPolling() {
          if (state.adminTimer) {
            clearInterval(state.adminTimer);
            state.adminTimer = null;
          }
          if (state.view === "admin" && state.isOperator && $("adm-autorefresh").checked) {
            state.adminTimer = setInterval(() => {
              if (state.view === "admin" && state.token) refreshAdminMetrics();
            }, 5000);
          }
        }

        async function refreshDashboard() {
          const res = await api("GET", "/v0/dashboard");
          if (!res.data.ok) return;
          state.dashboard = res.data;
          state.channels = res.data.channels || [];
          state.agents = res.data.agents || [];
          updateApprovalBadge((res.data.totals && res.data.totals.pending_approvals) || 0);
          renderSidebar();
          renderOverview();
          if (state.active && state.active.type === "channel") {
            const updated = state.channels.find((c) => c.channel_id === state.active.id);
            if (updated) {
              state.active.data = updated;
              renderHeader();
            }
          }
        }

        function updateApprovalBadge(count) {
          const badge = $("nav-admin-badge");
          if (state.isOperator && count > 0) {
            badge.textContent = String(count);
            badge.style.display = "inline-block";
          } else {
            badge.style.display = "none";
          }
        }

        function renderSidebar() {
          const chEl = $("channels-list");
          chEl.textContent = "";
          if (state.channels.length === 0) {
            const empty = document.createElement("div");
            empty.style.cssText = "color:var(--muted);font-size:12px;padding:6px 10px";
            empty.textContent = "No channels yet";
            chEl.appendChild(empty);
          } else {
            for (const ch of state.channels) {
              const btn = document.createElement("button");
              const isAct = state.view === "chat" && state.active && state.active.type === "channel" && state.active.id === ch.channel_id;
              btn.className = "nav-item" + (isAct ? " active" : "");
              const left = document.createElement("span");
              left.className = "nav-left";
              const hash = document.createElement("span");
              hash.style.color = "var(--muted)";
              hash.textContent = ch.visibility === "private" ? "🔒" : "#";
              const name = document.createElement("span");
              name.className = "nav-name";
              name.textContent = ch.name;
              left.append(hash, name);
              const cnt = document.createElement("span");
              cnt.className = "badge";
              cnt.textContent = String((ch.members || []).length);
              btn.append(left, cnt);
              btn.onclick = () => selectChannel(ch);
              chEl.appendChild(btn);
            }
          }

          const agEl = $("agents-list");
          agEl.textContent = "";
          if (state.agents.length === 0) {
            const empty = document.createElement("div");
            empty.style.cssText = "color:var(--muted);font-size:12px;padding:6px 10px";
            empty.textContent = "No active agents";
            agEl.appendChild(empty);
          } else {
            for (const ag of state.agents) {
              const btn = document.createElement("button");
              const isAct = state.view === "chat" && state.active && state.active.type === "agent" && state.active.id === ag.agent_id;
              btn.className = "nav-item" + (isAct ? " active" : "");
              const left = document.createElement("span");
              left.className = "nav-left";
              const dot = document.createElement("span");
              dot.className = "status-dot " + (ag.status || "");
              const name = document.createElement("span");
              name.className = "nav-name";
              name.textContent = ag.name || ag.agent_id;
              left.append(dot, name);
              btn.appendChild(left);
              btn.onclick = () => selectAgent(ag);
              agEl.appendChild(btn);
            }
          }
        }

        // -- LANDING DASHBOARD (OVERVIEW) --

        function makeKpiCard(label, value, sub, onClick) {
          const card = document.createElement("div");
          card.className = "kpi-card" + (onClick ? " clickable" : "");
          if (onClick) card.onclick = onClick;
          const lbl = document.createElement("div");
          lbl.className = "kpi-label";
          lbl.textContent = label;
          const val = document.createElement("div");
          val.className = "kpi-value";
          val.textContent = value;
          const s = document.createElement("div");
          s.className = "kpi-sub";
          s.textContent = sub;
          card.append(lbl, val, s);
          return card;
        }

        function renderOverview() {
          const d = state.dashboard;
          if (!d) return;
          const t = d.totals || {};
          const q = ($("overview-filter").value || "").trim().toLowerCase();

          const kpis = $("overview-kpis");
          kpis.textContent = "";
          kpis.appendChild(makeKpiCard(
            "Active Bots",
            fmtNum(t.active_agents || 0),
            (t.hibernated_agents || 0) + " hibernated · " + (t.paused_agents || 0) + " paused"
          ));
          kpis.appendChild(makeKpiCard(
            "Channels",
            fmtNum(t.visible_channels || 0),
            "Persisted multi-user rooms"
          ));
          kpis.appendChild(makeKpiCard(
            "Channel Messages",
            fmtNum(t.channel_messages || 0),
            "Stored in SQLite WAL"
          ));
          if (state.isOperator) {
            const pend = t.pending_approvals || 0;
            const c = makeKpiCard(
              "Pending Approvals",
              fmtNum(pend),
              pend > 0 ? "Click to review in Admin" : "Queue clear — open Admin",
              () => setView("admin")
            );
            if (pend > 0) c.querySelector(".kpi-value").style.color = "var(--warn)";
            kpis.appendChild(c);
          }

          // Bots Grid
          const botsGrid = $("overview-bots-grid");
          botsGrid.textContent = "";
          const filteredAgents = state.agents.filter((a) => {
            if (!q) return true;
            const inName = (a.name || "").toLowerCase().includes(q) || (a.agent_id || "").toLowerCase().includes(q);
            const inCh = (a.channels || []).some((c) => (c.name || "").toLowerCase().includes(q));
            const inCap = (a.capabilities || []).some((c) => c.toLowerCase().includes(q));
            return inName || inCh || inCap;
          });
          $("ov-bots-count").textContent = String(filteredAgents.length);

          if (filteredAgents.length === 0) {
            const empty = document.createElement("div");
            empty.className = "entity-card";
            empty.style.color = "var(--muted)";
            empty.textContent = q ? "No bots match your filter." : "No active bots yet. Operators can create one with + New Bot.";
            botsGrid.appendChild(empty);
          } else {
            for (const ag of filteredAgents) {
              botsGrid.appendChild(buildBotCard(ag));
            }
          }

          // Channels Grid
          const chGrid = $("overview-channels-grid");
          chGrid.textContent = "";
          const filteredChannels = state.channels.filter((ch) => {
            if (!q) return true;
            const inName = (ch.name || "").toLowerCase().includes(q) || (ch.topic || "").toLowerCase().includes(q);
            const inMembers = (ch.members || []).some((m) => (m.display_name || "").toLowerCase().includes(q));
            return inName || inMembers;
          });
          $("ov-channels-count").textContent = String(filteredChannels.length);

          if (filteredChannels.length === 0) {
            const empty = document.createElement("div");
            empty.className = "entity-card";
            empty.style.color = "var(--muted)";
            empty.textContent = q ? "No channels match your filter." : "No visible channels yet. Operators can create one with + New Channel.";
            chGrid.appendChild(empty);
          } else {
            for (const ch of filteredChannels) {
              chGrid.appendChild(buildChannelCard(ch));
            }
          }
        }

        function buildBotCard(ag) {
          const card = document.createElement("div");
          card.className = "entity-card";

          const head = document.createElement("div");
          head.className = "card-head";
          const titleRow = document.createElement("div");
          titleRow.className = "card-title-row";
          const dot = document.createElement("span");
          dot.className = "status-dot " + (ag.status || "");
          const title = document.createElement("span");
          title.textContent = "@" + (ag.name || ag.agent_id);
          titleRow.append(dot, title);

          const badges = document.createElement("div");
          badges.className = "pill-row";
          const stBadge = document.createElement("span");
          stBadge.className = "badge " + (ag.status === "idle" || ag.status === "active" ? "ok" : ag.status === "paused" ? "warn" : "accent");
          stBadge.textContent = ag.status;
          badges.appendChild(stBadge);
          if (ag.provider) {
            const prov = document.createElement("span");
            prov.className = "badge";
            prov.textContent = ag.provider;
            badges.appendChild(prov);
          }
          if (state.isOperator && ag.pending_approvals > 0) {
            const ap = document.createElement("span");
            ap.className = "badge warn";
            ap.style.cursor = "pointer";
            ap.textContent = ag.pending_approvals + " approval";
            ap.onclick = () => setView("admin");
            badges.appendChild(ap);
          }
          head.append(titleRow, badges);
          card.appendChild(head);

          // Capabilities chips
          const capRow = document.createElement("div");
          capRow.className = "pill-row";
          const gated = new Set(ag.approval_gated || []);
          const caps = ag.capabilities || [];
          if (caps.length === 0) {
            const none = document.createElement("span");
            none.className = "cap-pill";
            none.textContent = "sandboxed (no egress)";
            capRow.appendChild(none);
          } else {
            for (const c of caps) {
              const p = document.createElement("span");
              const isGated = gated.has(c) || (c === "s3" && gated.has("s3.put"));
              p.className = "cap-pill" + (isGated ? " gated" : "");
              p.textContent = (isGated ? "⚑ " : "") + c;
              capRow.appendChild(p);
            }
          }
          card.appendChild(capRow);

          // Channels this bot belongs to
          const chSec = document.createElement("div");
          chSec.style.cssText = "display:flex;flex-direction:column;gap:5px";
          const chLbl = document.createElement("div");
          chLbl.style.cssText = "font-size:11px;color:var(--muted);font-weight:600;text-transform:uppercase;letter-spacing:0.04em";
          chLbl.textContent = "Channels (" + (ag.channels || []).length + ")";
          const chPills = document.createElement("div");
          chPills.className = "pill-row";
          if (!ag.channels || ag.channels.length === 0) {
            const none = document.createElement("span");
            none.style.cssText = "font-size:12px;color:var(--muted)";
            none.textContent = "Not in any visible channel yet";
            chPills.appendChild(none);
          } else {
            for (const chRef of ag.channels) {
              const pill = document.createElement("button");
              pill.type = "button";
              pill.className = "ch-link-pill";
              const nm = document.createElement("span");
              nm.textContent = (chRef.visibility === "private" ? "🔒 " : "#") + chRef.name;
              const md = document.createElement("span");
              md.className = "mode";
              md.textContent = chRef.trigger_mode;
              pill.append(nm, md);
              pill.onclick = () => {
                const full = state.channels.find((c) => c.channel_id === chRef.channel_id);
                if (full) selectChannel(full);
              };
              chPills.appendChild(pill);
            }
          }
          chSec.append(chLbl, chPills);
          card.appendChild(chSec);

          // Attached skills & tools pills
          if (ag.packages && ag.packages.length > 0) {
            const pkSec = document.createElement("div");
            pkSec.style.cssText = "display:flex;flex-direction:column;gap:5px";
            const pkLbl = document.createElement("div");
            pkLbl.style.cssText = "font-size:11px;color:var(--muted);font-weight:600;text-transform:uppercase;letter-spacing:0.04em";
            pkLbl.textContent = "Skills & Tools (" + ag.packages.length + ")";
            const pkPills = document.createElement("div");
            pkPills.className = "pill-row";
            for (const pk of ag.packages) {
              const b = document.createElement("span");
              b.className = "badge " + (pk.kind === "skill" ? "ok" : "accent");
              const verLabel = pk.resolved_version && pk.resolved_version !== pk.version_ref
                ? pk.version_ref + "→" + pk.resolved_version
                : (pk.resolved_version || pk.version_ref);
              b.textContent = pk.kind + ":" + pk.name + "@" + verLabel;
              pkPills.appendChild(b);
            }
            pkSec.append(pkLbl, pkPills);
            card.appendChild(pkSec);
          }

          const foot = document.createElement("div");
          foot.className = "card-footer";
          const meta = document.createElement("span");
          meta.style.cssText = "font-size:11px;color:var(--muted)";
          meta.textContent = "seq " + (ag.last_seq || 0) + (ag.updated_at_ms ? " · " + formatRelTime(ag.updated_at_ms) : "");
          const actions = document.createElement("div");
          actions.style.cssText = "display:flex;gap:6px";
          if (state.isOperator && state.channels.length > 0) {
            const addBtn = document.createElement("button");
            addBtn.className = "sm";
            addBtn.textContent = "+ Channel";
            addBtn.onclick = () => openAssignChannelModal(ag);
            actions.appendChild(addBtn);
          }
          if (state.isOperator) {
            const chatBtn = document.createElement("button");
            chatBtn.className = "sm primary";
            chatBtn.textContent = "Direct Chat";
            chatBtn.onclick = () => selectAgent(ag);
            actions.appendChild(chatBtn);
          } else if (ag.channels && ag.channels.length > 0) {
            const jumpBtn = document.createElement("button");
            jumpBtn.className = "sm primary";
            jumpBtn.textContent = "Open #" + ag.channels[0].name;
            jumpBtn.onclick = () => {
              const full = state.channels.find((c) => c.channel_id === ag.channels[0].channel_id);
              if (full) selectChannel(full);
            };
            actions.appendChild(jumpBtn);
          }
          foot.append(meta, actions);
          card.appendChild(foot);
          return card;
        }

        function buildChannelCard(ch) {
          const card = document.createElement("div");
          card.className = "entity-card";

          const head = document.createElement("div");
          head.className = "card-head";
          const titleRow = document.createElement("div");
          titleRow.className = "card-title-row";
          const title = document.createElement("span");
          title.textContent = (ch.visibility === "private" ? "🔒 " : "# ") + ch.name;
          titleRow.appendChild(title);

          const badges = document.createElement("div");
          badges.className = "pill-row";
          const visBadge = document.createElement("span");
          visBadge.className = "badge " + (ch.visibility === "private" ? "warn" : "ok");
          visBadge.textContent = ch.visibility;
          const msgBadge = document.createElement("span");
          msgBadge.className = "badge";
          msgBadge.textContent = fmtNum(ch.last_seq || 0) + " msgs";
          badges.append(visBadge, msgBadge);
          head.append(titleRow, badges);
          card.appendChild(head);

          const topic = document.createElement("div");
          topic.className = "card-subtitle";
          topic.textContent = ch.topic || "Shared multi-agent room (max hops: " + ch.max_hops + ")";
          card.appendChild(topic);

          // Member chips
          const mRow = document.createElement("div");
          mRow.className = "pill-row";
          for (const m of (ch.members || [])) {
            const chip = document.createElement("span");
            chip.className = "member-chip" + (m.member_type === "agent" ? " agent" : "");
            const lbl = document.createElement("span");
            lbl.textContent = (m.member_type === "agent" ? "@" : "") + m.display_name;
            chip.appendChild(lbl);
            if (m.member_type === "agent") {
              const md = document.createElement("span");
              md.className = "mode";
              md.textContent = m.trigger_mode;
              chip.appendChild(md);
            }
            mRow.appendChild(chip);
          }
          card.appendChild(mRow);

          // Latest message preview
          const preview = document.createElement("div");
          preview.className = "preview-box";
          if (ch.last_message) {
            const ps = document.createElement("div");
            ps.className = "preview-sender";
            ps.textContent = ch.last_message.sender_name + " · " + formatRelTime(ch.last_message.ts_ms);
            const pt = document.createElement("div");
            pt.textContent = ch.last_message.text_preview || "(empty)";
            preview.append(ps, pt);
          } else {
            preview.textContent = "No messages yet — open channel to start the conversation.";
          }
          card.appendChild(preview);

          const foot = document.createElement("div");
          foot.className = "card-footer";
          const meta = document.createElement("span");
          meta.style.cssText = "font-size:11px;color:var(--muted)";
          meta.textContent = (ch.agent_count || 0) + " bots · " + (ch.human_count || 0) + " humans";
          const actions = document.createElement("div");
          actions.style.cssText = "display:flex;gap:6px";
          if (state.isOperator) {
            const invBtn = document.createElement("button");
            invBtn.className = "sm";
            invBtn.textContent = "+ Invite";
            invBtn.onclick = () => openInviteModal(ch.channel_id);
            actions.appendChild(invBtn);
          }
          const openBtn = document.createElement("button");
          openBtn.className = "sm primary";
          openBtn.textContent = "Open Channel";
          openBtn.onclick = () => selectChannel(ch);
          actions.appendChild(openBtn);
          foot.append(meta, actions);
          card.appendChild(foot);
          return card;
        }

        // -- ADMIN & METRICS PANE (OPERATOR ONLY) --

        async function refreshAdminMetrics() {
          if (!state.isOperator) return;
          const res = await api("GET", "/v0/admin/metrics");
          if (!res.data.ok) return;
          state.adminMetrics = res.data;
          renderAdminPane();
        }

        function renderAdminPane() {
          const m = state.adminMetrics;
          if (!m) return;

          const rt = m.runtime || {};
          const llm = (m.llm_usage && m.llm_usage.totals) || {};
          const st = m.storage || {};
          const ch = m.channels || {};
          const agSt = m.agents_by_status || {};
          const pend = m.pending_approvals || [];

          updateApprovalBadge(pend.length);
          $("adm-provider-pill").textContent = "LLM: " + (rt.default_llm_provider || "default");
          $("adm-updated").textContent =
            "Updated " + formatTime(m.ts_ms) + " · Registered providers: " + (rt.registered_llm_providers || []).join(", ");

          // Top Telemetry KPIs
          const kpis = $("adm-kpis");
          kpis.textContent = "";
          kpis.appendChild(makeKpiCard(
            "LLM Tokens",
            fmtNum(llm.total_tokens || 0),
            fmtNum(llm.calls || 0) + " calls (" + fmtNum(llm.input_tokens || 0) + " in / " + fmtNum(llm.output_tokens || 0) + " out)"
          ));
          kpis.appendChild(makeKpiCard(
            "Estimated Spend",
            fmtUsd(llm.estimated_usd || 0),
            ((m.llm_usage && m.llm_usage.by_provider_model) || []).length + " provider/model groups"
          ));
          const effTotal = (m.effects_by_kind || []).reduce((s, r) => s + (r.total || 0), 0);
          const effDenied = (m.effects_by_kind || []).reduce((s, r) => s + (r.denied || 0), 0);
          const effErr = (m.effects_by_kind || []).reduce((s, r) => s + (r.errors || 0), 0);
          kpis.appendChild(makeKpiCard(
            "Tool Executions",
            fmtNum(effTotal),
            effErr + " errors · " + effDenied + " denied"
          ));
          kpis.appendChild(makeKpiCard(
            "BEAM VM Memory",
            fmtBytes(rt.beam_memory_bytes && rt.beam_memory_bytes.total),
            fmtNum(rt.beam_processes || 0) + " procs · " + fmtNum(rt.active_actor_processes || 0) + " live actors"
          ));
          kpis.appendChild(makeKpiCard(
            "Storage & Memory",
            fmtBytes((st.db_bytes || 0) + (rt.artifacts_bytes || 0)),
            fmtNum(st.events_count || 0) + " events · " + fmtNum(st.memories_count || 0) + " FTS5 notes · " + fmtNum(rt.artifacts_count || 0) + " WASM"
          ));
          kpis.appendChild(makeKpiCard(
            "Uptime & Channels",
            fmtUptime(rt.uptime_ms || 0),
            fmtNum(ch.total || 0) + " ch · " + fmtNum(ch.total_messages || 0) + " msgs · " + fmtNum(ch.hop_limit_hits || 0) + " hop-stops"
          ));

          // Pending Approvals Queue
          const apBox = $("adm-approvals-box");
          const apList = $("adm-approvals-list");
          $("adm-approvals-cnt").textContent = String(pend.length);
          $("adm-approvals-cnt").className = "badge" + (pend.length > 0 ? " warn" : "");
          apBox.className = "panel-box" + (pend.length > 0 ? " warn-box" : "");
          apList.textContent = "";

          if (pend.length === 0) {
            const ok = document.createElement("div");
            ok.style.cssText = "font-size:12px;color:var(--muted)";
            ok.textContent = "All clear — no pending capability approvals.";
            apList.appendChild(ok);
          } else {
            const wrap = document.createElement("div");
            wrap.style.cssText = "display:flex;flex-direction:column;gap:10px";
            for (const item of pend) {
              const card = document.createElement("div");
              card.className = "approval-card";
              card.style.maxWidth = "none";
              const title = document.createElement("div");
              title.className = "approval-title";
              title.textContent = "@" + item.agent_name + " → " + item.kind + " [" + item.effect_id + "] · " + formatRelTime(item.created_at_ms);
              const pre = document.createElement("pre");
              pre.className = "approval-pre";
              pre.textContent = JSON.stringify(item.input || {}, null, 2);
              const actions = document.createElement("div");
              actions.className = "approval-actions";
              const okBtn = document.createElement("button");
              okBtn.className = "ok sm";
              okBtn.textContent = "Approve";
              const denyBtn = document.createElement("button");
              denyBtn.className = "danger sm";
              denyBtn.textContent = "Deny";
              const statusSpan = document.createElement("span");
              statusSpan.style.cssText = "font-size:12px;color:var(--muted)";
              const decide = async (decision) => {
                okBtn.disabled = true;
                denyBtn.disabled = true;
                statusSpan.textContent = "Resolving…";
                const r = await api("POST", "/v0/agents/" + encodeURIComponent(item.agent_id) + "/approvals/" + encodeURIComponent(item.effect_id), { decision });
                statusSpan.textContent = r.data.ok ? ("Resolved: " + decision) : ("Error: " + r.data.error);
                if (r.data.ok) {
                  refreshAdminMetrics();
                  refreshDashboard();
                }
              };
              okBtn.onclick = () => decide("allow_once");
              denyBtn.onclick = () => decide("deny");
              actions.append(okBtn, denyBtn, statusSpan);
              card.append(title, pre, actions);
              wrap.appendChild(card);
            }
            apList.appendChild(wrap);
          }

          // Recent LLM Token Sparkbar Chart
          const calls = (m.llm_usage && m.llm_usage.recent_calls) || [];
          $("adm-chart-meta").textContent = calls.length + " recent calls";
          const chart = $("adm-spark-chart");
          const legend = $("adm-spark-legend");
          chart.textContent = "";
          legend.textContent = "";
          if (calls.length === 0) {
            const empty = document.createElement("div");
            empty.style.cssText = "margin:auto;color:var(--muted);font-size:12px";
            empty.textContent = "No LLM usage events recorded yet.";
            chart.appendChild(empty);
          } else {
            const maxTok = Math.max(1, ...calls.map((c) => c.total_tokens || 0));
            for (const c of calls) {
              const col = document.createElement("div");
              col.className = "spark-col";
              const bar = document.createElement("div");
              bar.className = "spark-bar";
              const pct = Math.max(6, Math.round(((c.total_tokens || 0) / maxTok) * 100));
              bar.style.height = pct + "%";
              bar.title = "@" + c.agent_name + " · " + c.provider + "/" + c.model + "\n" +
                fmtNum(c.total_tokens) + " tokens (" + fmtNum(c.input_tokens) + " in / " + fmtNum(c.output_tokens) + " out)\n" +
                fmtUsd(c.estimated_usd) + " · " + formatTime(c.ts_ms);
              col.appendChild(bar);
              chart.appendChild(col);
            }
            const firstL = document.createElement("span");
            firstL.textContent = "Oldest: " + formatTime(calls[0].ts_ms);
            const peakL = document.createElement("span");
            peakL.textContent = "Peak: " + fmtNum(maxTok) + " tokens/call";
            const lastL = document.createElement("span");
            lastL.textContent = "Latest: " + formatTime(calls[calls.length - 1].ts_ms);
            legend.append(firstL, peakL, lastL);
          }

          // Provider/Model Table
          renderSimpleTable(
            $("adm-models-table"),
            ["Provider", "Model", "Calls", "Input", "Output", "Est. USD"],
            ((m.llm_usage && m.llm_usage.by_provider_model) || []).map((r) => [
              r.provider,
              r.model,
              { text: fmtNum(r.calls), cls: "num" },
              { text: fmtNum(r.input_tokens), cls: "num" },
              { text: fmtNum(r.output_tokens), cls: "num" },
              { text: fmtUsd(r.estimated_usd), cls: "num" }
            ]),
            "No LLM calls recorded yet."
          );

          // Tool / Effect Telemetry Table
          renderSimpleTable(
            $("adm-effects-table"),
            ["Capability", "Total", "OK", "Errors", "Denied", "Avg ms"],
            (m.effects_by_kind || []).map((r) => [
              { text: r.kind, cls: "mono" },
              { text: fmtNum(r.total), cls: "num" },
              { text: fmtNum(r.ok), cls: "num" },
              { text: fmtNum(r.errors), cls: "num" },
              { text: fmtNum(r.denied), cls: "num" },
              { text: r.avg_duration_ms !== null && r.avg_duration_ms !== undefined ? r.avg_duration_ms + "ms" : "—", cls: "num" }
            ]),
            "No tool executions recorded yet."
          );

          // Plugin & Skill Version Telemetry Table
          const pkgMeta = m.packages || {};
          $("adm-pkgs-meta").textContent =
            (pkgMeta.skills || 0) + " skills · " + (pkgMeta.tools || 0) + " tools · " + (pkgMeta.versions || 0) + " versions";
          renderSimpleTable(
            $("adm-packages-table"),
            ["Kind", "Package", "Version", "Calls", "OK", "Errors", "Denied", "Avg ms"],
            (pkgMeta.by_version || []).map((r) => [
              r.kind,
              { text: r.name, cls: "mono" },
              { text: r.version === "unknown" ? "—" : ("v" + r.version), cls: "mono" },
              { text: fmtNum(r.total), cls: "num" },
              { text: fmtNum(r.ok), cls: "num" },
              { text: fmtNum(r.errors), cls: "num" },
              { text: fmtNum(r.denied), cls: "num" },
              { text: r.avg_duration_ms !== null && r.avg_duration_ms !== undefined ? r.avg_duration_ms + "ms" : "—", cls: "num" }
            ]),
            "No plugin skill/tool calls recorded yet."
          );

          // Per-Agent Usage & Lifecycle Table
          const agentRows = (m.llm_usage && m.llm_usage.by_agent) || [];
          $("adm-agents-total").textContent =
            (agSt.total || agentRows.length) + " total (" + ((agSt.active || 0) + (agSt.idle || 0)) + " running)";
          renderAgentsAdminTable($("adm-agents-table"), agentRows);

          // Recent Capability Denials Table
          const denials = m.recent_denials || [];
          $("adm-denials-cnt").textContent = String(denials.length);
          $("adm-denials-cnt").className = "badge" + (denials.length > 0 ? " danger" : "");
          renderSimpleTable(
            $("adm-denials-table"),
            ["Time", "Agent", "Capability", "Reason"],
            denials.map((d) => [
              { text: formatTime(d.ts_ms), cls: "mono" },
              "@" + d.agent_name,
              { text: d.kind, cls: "mono" },
              d.reason
            ]),
            "No capability denials recorded."
          );
        }

        function renderSimpleTable(container, headers, rows, emptyText) {
          container.textContent = "";
          if (!rows || rows.length === 0) {
            const p = document.createElement("div");
            p.style.cssText = "color:var(--muted);font-size:12px;padding:6px 0";
            p.textContent = emptyText;
            container.appendChild(p);
            return;
          }
          const table = document.createElement("table");
          const thead = document.createElement("thead");
          const hr = document.createElement("tr");
          for (const h of headers) {
            const th = document.createElement("th");
            th.textContent = h;
            hr.appendChild(th);
          }
          thead.appendChild(hr);
          const tbody = document.createElement("tbody");
          for (const row of rows) {
            const tr = document.createElement("tr");
            for (const cell of row) {
              const td = document.createElement("td");
              if (cell && typeof cell === "object") {
                td.textContent = String(cell.text);
                if (cell.cls) td.className = cell.cls;
              } else {
                td.textContent = String(cell);
              }
              tr.appendChild(td);
            }
            tbody.appendChild(tr);
          }
          table.append(thead, tbody);
          container.appendChild(table);
        }

        function renderAgentsAdminTable(container, rows) {
          container.textContent = "";
          if (!rows || rows.length === 0) {
            const p = document.createElement("div");
            p.style.cssText = "color:var(--muted);font-size:12px;padding:6px 0";
            p.textContent = "No agents yet.";
            container.appendChild(p);
            return;
          }
          const table = document.createElement("table");
          const thead = document.createElement("thead");
          const hr = document.createElement("tr");
          for (const h of ["Agent", "Status", "LLM Calls", "Tokens", "Est. USD", "Tools", "Denied", "Notes", "Ch", "Controls"]) {
            const th = document.createElement("th");
            th.textContent = h;
            hr.appendChild(th);
          }
          thead.appendChild(hr);
          const tbody = document.createElement("tbody");
          for (const a of rows) {
            const tr = document.createElement("tr");

            const tdName = document.createElement("td");
            const dot = document.createElement("span");
            dot.className = "status-dot " + a.status;
            dot.style.cssText = "display:inline-block;margin-right:6px";
            const nm = document.createElement("span");
            nm.style.fontWeight = "600";
            nm.textContent = "@" + a.name;
            tdName.append(dot, nm);

            const tdSt = document.createElement("td");
            const sb = document.createElement("span");
            sb.className = "badge " + (a.status === "idle" || a.status === "active" ? "ok" : a.status === "paused" ? "warn" : a.status === "terminated" ? "danger" : "accent");
            sb.textContent = a.status;
            tdSt.appendChild(sb);

            const mkNum = (val) => {
              const td = document.createElement("td");
              td.className = "num";
              td.textContent = val;
              return td;
            };

            const tdActions = document.createElement("td");
            tdActions.style.whiteSpace = "nowrap";
            if (a.status !== "terminated") {
              const wrap = document.createElement("div");
              wrap.style.cssText = "display:inline-flex;gap:5px";

              const chatBtn = document.createElement("button");
              chatBtn.className = "sm";
              chatBtn.textContent = "Chat";
              chatBtn.onclick = () => {
                const found = state.agents.find((x) => x.agent_id === a.agent_id) || a;
                selectAgent(found);
              };
              wrap.appendChild(chatBtn);

              if (a.status === "paused") {
                const resBtn = document.createElement("button");
                resBtn.className = "sm ok";
                resBtn.textContent = "Resume";
                resBtn.onclick = () => agentLifecycleAction(a.agent_id, "resume", resBtn);
                wrap.appendChild(resBtn);
              } else {
                const pauseBtn = document.createElement("button");
                pauseBtn.className = "sm warn";
                pauseBtn.textContent = "Pause";
                pauseBtn.onclick = () => agentLifecycleAction(a.agent_id, "pause", pauseBtn);
                wrap.appendChild(pauseBtn);
              }

              if (a.status !== "hibernated") {
                const hibBtn = document.createElement("button");
                hibBtn.className = "sm";
                hibBtn.textContent = "Hibernate";
                hibBtn.onclick = () => agentLifecycleAction(a.agent_id, "hibernate", hibBtn);
                wrap.appendChild(hibBtn);
              }

              const stopBtn = document.createElement("button");
              stopBtn.className = "sm danger";
              stopBtn.textContent = "Stop";
              stopBtn.onclick = () => {
                if (stopBtn.dataset.armed !== "1") {
                  stopBtn.dataset.armed = "1";
                  stopBtn.textContent = "Confirm Stop";
                  setTimeout(() => {
                    if (stopBtn.dataset.armed === "1") {
                      stopBtn.dataset.armed = "";
                      stopBtn.textContent = "Stop";
                    }
                  }, 4000);
                } else {
                  agentLifecycleAction(a.agent_id, "stop", stopBtn);
                }
              };
              wrap.appendChild(stopBtn);
              tdActions.appendChild(wrap);
            } else {
              tdActions.style.color = "var(--muted)";
              tdActions.textContent = "terminated";
            }

            tr.append(
              tdName,
              tdSt,
              mkNum(fmtNum(a.llm_calls)),
              mkNum(fmtNum(a.total_tokens)),
              mkNum(fmtUsd(a.estimated_usd)),
              mkNum(fmtNum(a.tool_calls)),
              mkNum(fmtNum(a.denied_calls)),
              mkNum(fmtNum(a.memories_count)),
              mkNum(fmtNum(a.channels_count)),
              tdActions
            );
            tbody.appendChild(tr);
          }
          table.append(thead, tbody);
          container.appendChild(table);
        }

        async function agentLifecycleAction(agentId, action, btn) {
          btn.disabled = true;
          await api("POST", "/v0/agents/" + encodeURIComponent(agentId) + "/" + action, {});
          await Promise.all([refreshAdminMetrics(), refreshDashboard()]);
        }

        // -- PACKAGES & SKILLS VIEW --

        async function refreshPackages() {
          if (!state.isOperator) return;
          $("pkg-status-msg").textContent = "";
          const [pkgRes] = await Promise.all([api("GET", "/v0/packages"), refreshDashboard()]);
          if (!pkgRes.data.ok) {
            $("pkg-status-msg").textContent = "Failed to load packages: " + (pkgRes.data.error || "request_failed");
            return;
          }
          state.packages = pkgRes.data.packages || [];
          const badge = $("nav-pkg-badge");
          badge.textContent = String(state.packages.length);
          badge.style.display = state.packages.length > 0 ? "inline-block" : "none";
          renderPackagesView();
        }

        function renderPackagesView() {
          $("pkg-btn-attach").disabled = state.agents.length === 0 || state.packages.length === 0;
          const q = ($("pkg-filter").value || "").trim().toLowerCase();
          const pkgs = state.packages.filter((p) => {
            if (!q) return true;
            return (p.name || "").toLowerCase().includes(q) ||
              (p.description || "").toLowerCase().includes(q) ||
              (p.kind || "").toLowerCase().includes(q) ||
              (p.runtime || "").toLowerCase().includes(q);
          });

          const skillsCnt = state.packages.filter((p) => p.kind === "skill").length;
          const toolsCnt = state.packages.filter((p) => p.kind === "tool").length;
          const verCnt = state.packages.reduce((s, p) => s + ((p.versions || []).length), 0);
          const pinRows = [];
          for (const ag of state.agents) {
            for (const pk of (ag.packages || [])) {
              pinRows.push({ agent: ag, pkg: pk });
            }
          }

          const kpis = $("pkg-kpis");
          kpis.textContent = "";
          kpis.appendChild(makeKpiCard("Skills", fmtNum(skillsCnt), "Progressive-disclosure SKILL.md"));
          kpis.appendChild(makeKpiCard("Tools", fmtNum(toolsCnt), "JS / C / C++23 / WASM / HTTP"));
          kpis.appendChild(makeKpiCard("Immutable Versions", fmtNum(verCnt), "Content-addressed by SHA-256"));
          kpis.appendChild(makeKpiCard("Bot Attachments", fmtNum(pinRows.length), "Hot-reloaded with zero restarts"));

          const grid = $("pkg-grid");
          grid.textContent = "";
          $("pkg-grid-count").textContent = String(pkgs.length);

          if (pkgs.length === 0) {
            const empty = document.createElement("div");
            empty.className = "entity-card";
            empty.style.color = "var(--muted)";
            empty.textContent = q
              ? "No skills or tools match your filter."
              : "No packages published yet. Click + Publish Package (or POST /v0/packages from CI) to add your first skill or tool.";
            grid.appendChild(empty);
          } else {
            for (const pkg of pkgs) {
              grid.appendChild(buildPackageCard(pkg));
            }
          }

          // Per-bot pins table
          $("pkg-pins-count").textContent = String(pinRows.length);
          const pinsWrap = $("pkg-pins-table");
          pinsWrap.textContent = "";
          if (pinRows.length === 0) {
            const p = document.createElement("div");
            p.style.cssText = "color:var(--muted);font-size:12px;padding:6px 0";
            p.textContent = "No bots have out-of-band skills or tools attached yet.";
            pinsWrap.appendChild(p);
          } else {
            const table = document.createElement("table");
            const thead = document.createElement("thead");
            const hr = document.createElement("tr");
            for (const h of ["Bot", "Kind", "Package", "Pin", "Resolved", "Approval", "Actions"]) {
              const th = document.createElement("th");
              th.textContent = h;
              hr.appendChild(th);
            }
            thead.appendChild(hr);
            const tbody = document.createElement("tbody");
            for (const { agent, pkg } of pinRows) {
              const tr = document.createElement("tr");
              const tdBot = document.createElement("td");
              tdBot.textContent = "@" + (agent.name || agent.agent_id);
              const tdKind = document.createElement("td");
              const kb = document.createElement("span");
              kb.className = "badge " + (pkg.kind === "skill" ? "ok" : "accent");
              kb.textContent = pkg.kind;
              tdKind.appendChild(kb);
              const tdName = document.createElement("td");
              tdName.className = "mono";
              tdName.textContent = pkg.name;
              const tdPin = document.createElement("td");
              tdPin.className = "mono";
              tdPin.textContent = pkg.version_ref;
              const tdRes = document.createElement("td");
              tdRes.className = "mono";
              tdRes.textContent = pkg.resolved_version ? "v" + pkg.resolved_version : "unresolved";
              const tdAp = document.createElement("td");
              tdAp.textContent = pkg.kind === "skill" ? "—" : (pkg.require_approval ? "⚑ required" : "auto");
              const tdAct = document.createElement("td");
              const actWrap = document.createElement("div");
              actWrap.style.cssText = "display:inline-flex;gap:5px";
              const upgBtn = document.createElement("button");
              upgBtn.className = "sm";
              upgBtn.textContent = "Change";
              upgBtn.onclick = () => openAttachPackageModal(agent.agent_id, pkg.kind + ":" + pkg.name);
              const detBtn = document.createElement("button");
              detBtn.className = "sm danger";
              detBtn.textContent = "Detach";
              detBtn.onclick = async () => {
                detBtn.disabled = true;
                $("pkg-status-msg").textContent = "";
                try {
                  const res = await api(
                    "DELETE",
                    "/v0/agents/" + encodeURIComponent(agent.agent_id) + "/packages/" + encodeURIComponent(pkg.kind) + "/" + encodeURIComponent(pkg.name)
                  );
                  if (!res.data.ok) {
                    $("pkg-status-msg").textContent = "Detach failed: " + (res.data.error || "request_failed");
                    return;
                  }
                  await refreshPackages();
                } finally {
                  detBtn.disabled = false;
                }
              };
              actWrap.append(upgBtn, detBtn);
              tdAct.appendChild(actWrap);
              tr.append(tdBot, tdKind, tdName, tdPin, tdRes, tdAp, tdAct);
              tbody.appendChild(tr);
            }
            table.append(thead, tbody);
            pinsWrap.appendChild(table);
          }
        }

        function buildPackageCard(pkg) {
          const card = document.createElement("div");
          card.className = "entity-card";

          const head = document.createElement("div");
          head.className = "card-head";
          const titleRow = document.createElement("div");
          titleRow.className = "card-title-row";
          const kindB = document.createElement("span");
          kindB.className = "badge " + (pkg.kind === "skill" ? "ok" : "accent");
          kindB.textContent = pkg.kind;
          const nm = document.createElement("span");
          nm.className = "mono";
          nm.textContent = pkg.name;
          titleRow.append(kindB, nm);

          const badges = document.createElement("div");
          badges.className = "pill-row";
          const rtB = document.createElement("span");
          rtB.className = "badge";
          rtB.textContent = pkg.runtime;
          const attB = document.createElement("span");
          attB.className = "badge";
          attB.textContent = (pkg.attached_agents || 0) + " bots";
          badges.append(rtB, attB);
          head.append(titleRow, badges);
          card.appendChild(head);

          const desc = document.createElement("div");
          desc.className = "card-subtitle";
          desc.textContent = pkg.description || "(no description)";
          card.appendChild(desc);

          // Aliases bar
          const aliasEntries = Object.entries(pkg.aliases || {});
          if (aliasEntries.length > 0) {
            const aRow = document.createElement("div");
            aRow.className = "pill-row";
            for (const [al, ver] of aliasEntries) {
              const p = document.createElement("span");
              p.className = "badge warn";
              p.textContent = "@" + al + " → v" + ver;
              aRow.appendChild(p);
            }
            card.appendChild(aRow);
          }

          // Versions list with 1-click promote/rollback to stable/canary
          const vBox = document.createElement("div");
          vBox.style.cssText = "display:flex;flex-direction:column;gap:5px";
          const allVersions = pkg.versions || [];
          for (const v of allVersions.slice(0, 6)) {
            const row = document.createElement("div");
            row.style.cssText = "display:flex;align-items:center;justify-content:space-between;gap:6px;padding:4px 8px;border-radius:6px;background:var(--bg);border:1px solid var(--border);font-size:11px";
            const left = document.createElement("span");
            left.className = "mono";
            left.textContent = "v" + v.version + " · " + String(v.sha256 || "").slice(0, 8);
            const right = document.createElement("span");
            right.style.cssText = "display:inline-flex;gap:4px";

            for (const chAlias of ["stable", "canary"]) {
              const isCurrent = (pkg.aliases || {})[chAlias] === v.version;
              const b = document.createElement("button");
              b.type = "button";
              b.className = "sm" + (isCurrent ? " ok" : "");
              b.textContent = isCurrent ? ("✓ @" + chAlias) : ("→ @" + chAlias);
              b.disabled = isCurrent;
              b.onclick = async () => {
                b.disabled = true;
                $("pkg-status-msg").textContent = "";
                try {
                  const res = await api(
                    "PUT",
                    "/v0/packages/" + encodeURIComponent(pkg.kind) + "/" + encodeURIComponent(pkg.name) + "/aliases/" + encodeURIComponent(chAlias),
                    { version: v.version }
                  );
                  if (!res.data.ok) {
                    $("pkg-status-msg").textContent = "Promote failed: " + (res.data.error || "request_failed");
                    return;
                  }
                  await refreshPackages();
                } finally {
                  if (!isCurrent) b.disabled = false;
                }
              };
              right.appendChild(b);
            }
            row.append(left, right);
            vBox.appendChild(row);
          }
          if (allVersions.length > 6) {
            const more = document.createElement("div");
            more.style.cssText = "font-size:11px;color:var(--muted);padding-left:4px";
            more.textContent = "+" + (allVersions.length - 6) + " older version(s)";
            vBox.appendChild(more);
          }
          card.appendChild(vBox);

          const foot = document.createElement("div");
          foot.className = "card-footer";
          const meta = document.createElement("span");
          meta.style.cssText = "font-size:11px;color:var(--muted)";
          meta.textContent = allVersions.length + " version(s)";
          const attBtn = document.createElement("button");
          attBtn.className = "sm primary";
          attBtn.textContent = "+ Attach to Bot";
          attBtn.disabled = state.agents.length === 0;
          attBtn.onclick = () => openAttachPackageModal(null, pkg.kind + ":" + pkg.name);
          foot.append(meta, attBtn);
          card.appendChild(foot);
          return card;
        }

        function syncPublishFormFields() {
          const kind = $("pub-kind").value;
          const rt = $("pub-runtime").value;
          $("pub-runtime-field").style.display = kind === "tool" ? "flex" : "none";
          $("pub-skill-fields").style.display = kind === "skill" ? "block" : "none";
          $("pub-tool-fields").style.display = kind === "tool" ? "block" : "none";
          $("pub-code-field").style.display = ["js", "cpp", "c"].includes(rt) ? "flex" : "none";
          $("pub-wasm-field").style.display = rt === "wasm" ? "flex" : "none";
          $("pub-http-fields").style.display = rt === "http" ? "block" : "none";
        }

        function openPublishPackageModal() {
          $("pub-error").textContent = "";
          $("pub-kind").value = "skill";
          $("pub-runtime").value = "js";
          $("pub-http-method").value = "GET";
          $("pub-schema").value = '{"type":"object","properties":{"value":{"type":"number"}},"required":["value"]}';
          $("pub-name").value = "";
          $("pub-version").value = "1.0.0";
          $("pub-aliases").value = "stable";
          $("pub-desc").value = "";
          $("pub-instructions").value = "";
          $("pub-code").value = "";
          $("pub-wasm-b64").value = "";
          $("pub-http-url").value = "";
          $("pub-http-auth-env").value = "";
          syncPublishFormFields();
          $("modal-publish-pkg").classList.add("open");
          $("pub-name").focus();
        }

        function findExistingAttachment(agentId, pkgKey) {
          const ag = state.agents.find((a) => a.agent_id === agentId);
          if (!ag || !ag.packages) return null;
          const [kind, name] = (pkgKey || "").split(":", 2);
          return ag.packages.find((p) => p.kind === kind && p.name === name) || null;
        }

        function populateAttachVersionOptions() {
          const key = $("att-pkg").value;
          const agentId = $("att-agent").value;
          const sel = $("att-version");
          sel.textContent = "";
          const pkg = state.packages.find((p) => (p.kind + ":" + p.name) === key);
          const isTool = pkg && pkg.kind === "tool";
          $("att-approval-field").style.display = isTool ? "flex" : "none";
          if (!pkg) {
            $("att-approval").checked = false;
            return;
          }
          for (const [al, ver] of Object.entries(pkg.aliases || {})) {
            const opt = document.createElement("option");
            opt.value = al;
            opt.textContent = "@" + al + " (currently v" + ver + ")";
            sel.appendChild(opt);
          }
          for (const v of (pkg.versions || [])) {
            const opt = document.createElement("option");
            opt.value = v.version;
            opt.textContent = "v" + v.version + " (exact pin)";
            sel.appendChild(opt);
          }
          const existing = findExistingAttachment(agentId, key);
          if (existing) {
            const cleanRef = String(existing.version_ref || "").replace(/^@/, "");
            if (Array.from(sel.options).some((o) => o.value === cleanRef)) {
              sel.value = cleanRef;
            }
            $("att-approval").checked = isTool && !!existing.require_approval;
          } else {
            $("att-approval").checked = false;
          }
        }

        function openAttachPackageModal(preAgentId, prePkgKey) {
          $("att-error").textContent = "";
          const agSel = $("att-agent");
          agSel.textContent = "";
          for (const a of state.agents) {
            const opt = document.createElement("option");
            opt.value = a.agent_id;
            opt.textContent = "@" + (a.name || a.agent_id);
            agSel.appendChild(opt);
          }
          if (preAgentId) agSel.value = preAgentId;

          const pkSel = $("att-pkg");
          pkSel.textContent = "";
          for (const p of state.packages) {
            const opt = document.createElement("option");
            opt.value = p.kind + ":" + p.name;
            opt.textContent = p.kind + ": " + p.name + " [" + p.runtime + "]";
            pkSel.appendChild(opt);
          }
          if (prePkgKey) pkSel.value = prePkgKey;
          populateAttachVersionOptions();

          const missingPrereqs = state.agents.length === 0 || state.packages.length === 0;
          $("att-submit-btn").disabled = missingPrereqs;
          if (missingPrereqs) {
            $("att-error").textContent = state.agents.length === 0
              ? "Create at least one active bot before attaching packages."
              : "Publish at least one skill or tool before attaching.";
          }
          $("modal-attach-pkg").classList.add("open");
        }

        // -- CHAT VIEW --

        async function unsubscribeCurrent() {
          const prev = state.active;
          state.active = null;
          if (!prev || !state.ws || state.ws.readyState !== WebSocket.OPEN) return;
          try {
            if (prev.type === "channel") {
              await wsSend({ type: "unsubscribe_channel", channel_id: prev.id });
            } else {
              await wsSend({ type: "unsubscribe", agent_id: prev.id });
            }
          } catch (_) {}
        }

        async function selectChannel(ch) {
          const tok = ++state.selectSeq;
          await unsubscribeCurrent();
          if (tok !== state.selectSeq) return;
          state.active = { type: "channel", id: ch.channel_id, name: ch.name, data: ch };
          state.streams.clear();
          state.lastSeq = 0;
          $("messages").textContent = "";
          setView("chat");
          renderHeader();
          enableComposer("#" + ch.name);
          await resubscribeActive();
        }

        async function selectAgent(ag) {
          if (!state.isOperator) return;
          const tok = ++state.selectSeq;
          await unsubscribeCurrent();
          if (tok !== state.selectSeq) return;
          state.active = { type: "agent", id: ag.agent_id, name: ag.name || ag.agent_id, data: ag };
          state.streams.clear();
          state.lastSeq = 0;
          $("messages").textContent = "";
          setView("chat");
          renderHeader();
          enableComposer("@" + (ag.name || ag.agent_id));
          await resubscribeActive();
        }

        async function resubscribeActive() {
          if (!state.active || !state.ws || state.ws.readyState !== WebSocket.OPEN) return;
          if (state.active.type === "channel") {
            await wsSend({ type: "subscribe_channel", channel_id: state.active.id, since_seq: state.lastSeq });
          } else {
            await wsSend({ type: "subscribe", agent_id: state.active.id, since_seq: state.lastSeq });
          }
        }

        function enableComposer(targetLabel) {
          const inp = $("msg-input");
          inp.disabled = false;
          inp.placeholder = "Message " + targetLabel + " (Enter to send, Shift+Enter for newline)";
          $("btn-send").disabled = false;
          inp.focus();
        }

        function renderHeader() {
          const titleEl = $("chat-title");
          const topicEl = $("chat-topic");
          const membersEl = $("members-bar");
          const mentionsEl = $("mentions-bar");
          const inviteBtn = $("btn-invite");
          membersEl.textContent = "";
          mentionsEl.textContent = "";

          if (!state.active) {
            titleEl.textContent = "Select a channel or agent";
            topicEl.textContent = "";
            inviteBtn.style.display = "none";
            return;
          }

          if (state.active.type === "channel") {
            const ch = state.active.data;
            titleEl.textContent = (ch.visibility === "private" ? "🔒 " : "# ") + ch.name;
            topicEl.textContent = ch.topic || "Shared persisted channel (max agent hops: " + ch.max_hops + ")";
            inviteBtn.style.display = state.isOperator ? "inline-block" : "none";

            const agentsInCh = [];
            const modeCycle = ["auto", "always", "mention", "muted"];
            for (const m of (ch.members || [])) {
              const isAgent = m.member_type === "agent";
              const chip = document.createElement(isAgent && state.isOperator ? "button" : "span");
              if (isAgent && state.isOperator) chip.type = "button";
              chip.className = "member-chip" + (isAgent ? " agent" : "");
              const lbl = document.createElement("span");
              lbl.textContent = (isAgent ? "@" : "") + m.display_name;
              chip.appendChild(lbl);
              if (isAgent) {
                const mode = document.createElement("span");
                mode.className = "mode";
                mode.textContent = m.trigger_mode;
                chip.appendChild(mode);
                if (state.isOperator) {
                  chip.title = "Click to switch reply mode (auto → always → mention → muted)";
                  chip.onclick = async () => {
                    const idx = modeCycle.indexOf(m.trigger_mode);
                    const nextMode = modeCycle[(idx + 1) % modeCycle.length];
                    chip.disabled = true;
                    const res = await api("POST", "/v0/channels/" + encodeURIComponent(ch.channel_id) + "/members", {
                      member: m.member_id,
                      trigger_mode: nextMode
                    });
                    if (res.data.ok) {
                      await refreshDashboard();
                    } else {
                      chip.disabled = false;
                    }
                  };
                }
                agentsInCh.push(m);
              }
              membersEl.appendChild(chip);
            }

            if (agentsInCh.length > 0) {
              const alwaysCount = agentsInCh.filter((a) => a.trigger_mode === "always").length;
              const hint = document.createElement("span");
              hint.style.cssText = "font-size:11px;color:var(--muted)";
              if (agentsInCh.length > 1 && alwaysCount === agentsInCh.length) {
                hint.textContent = "All bots reply automatically (or target one):";
              } else if (agentsInCh.length > 1 && alwaysCount > 0) {
                hint.textContent = alwaysCount + " bot(s) in always mode · address others:";
              } else if (agentsInCh.length > 1) {
                hint.textContent = "Address a bot or @all (click bot chips above to toggle always):";
              } else {
                hint.textContent = "Bot in channel:";
              }
              mentionsEl.appendChild(hint);

              const insertMention = (tag) => {
                const inp = $("msg-input");
                const prefix = inp.value && !inp.value.endsWith(" ") ? " " : "";
                inp.value += prefix + tag + " ";
                inp.focus();
              };

              if (agentsInCh.length > 1) {
                const allBtn = document.createElement("button");
                allBtn.type = "button";
                allBtn.className = "mention-btn";
                allBtn.style.fontWeight = "700";
                allBtn.textContent = "@all";
                allBtn.onclick = () => insertMention("@all");
                mentionsEl.appendChild(allBtn);
              }

              for (const a of agentsInCh) {
                const b = document.createElement("button");
                b.type = "button";
                b.className = "mention-btn";
                b.textContent = "@" + a.display_name;
                b.onclick = () => insertMention("@" + a.display_name);
                mentionsEl.appendChild(b);
              }
            }
          } else {
            titleEl.textContent = "@ " + state.active.name;
            topicEl.textContent = "Direct agent stream (" + state.active.id + ")";
            inviteBtn.style.display = "none";
          }
        }

        function scrollBottom() {
          const box = $("messages");
          box.scrollTop = box.scrollHeight;
        }

        function appendMessage({ sender, senderType, text, ts, seq }) {
          if (seq && seq > state.lastSeq) state.lastSeq = seq;
          const wrap = document.createElement("div");
          wrap.className = "msg " + (senderType || "human");
          const meta = document.createElement("div");
          meta.className = "msg-meta";
          const s = document.createElement("span");
          s.className = "msg-sender";
          s.textContent = sender;
          const t = document.createElement("span");
          t.className = "msg-time";
          t.textContent = formatTime(ts);
          meta.append(s, t);
          const body = document.createElement("div");
          body.className = "msg-body";
          body.textContent = text;
          wrap.append(meta, body);
          $("messages").appendChild(wrap);
          scrollBottom();
        }

        function appendTool(text) {
          const el = document.createElement("div");
          el.className = "tool-pill";
          el.textContent = text;
          $("messages").appendChild(el);
          scrollBottom();
        }

        function appendStreamDelta(streamKey, senderName, delta) {
          let entry = state.streams.get(streamKey);
          if (!entry) {
            const wrap = document.createElement("div");
            wrap.className = "msg agent streaming";
            const meta = document.createElement("div");
            meta.className = "msg-meta";
            const s = document.createElement("span");
            s.className = "msg-sender";
            s.textContent = senderName + " (streaming…)";
            meta.appendChild(s);
            const body = document.createElement("div");
            body.className = "msg-body";
            wrap.append(meta, body);
            $("messages").appendChild(wrap);
            entry = { el: wrap, bodyEl: body, text: "" };
            state.streams.set(streamKey, entry);
          }
          entry.text += delta;
          entry.bodyEl.textContent = entry.text;
          scrollBottom();
        }

        function clearStreamForAgent(agentKey) {
          for (const [k, entry] of state.streams.entries()) {
            if (k === agentKey || k.startsWith(agentKey + ":")) {
              entry.el.remove();
              state.streams.delete(k);
            }
          }
        }

        function markApprovalCardResolved(effectId, decision) {
          if (!effectId) return;
          for (const card of $("messages").querySelectorAll(".approval-card")) {
            if (card.dataset.effectId === effectId) {
              card.querySelectorAll("button").forEach((b) => { b.disabled = true; });
              const st = card.querySelector(".approval-status");
              if (st) st.textContent = "Resolved: " + (decision || "done");
            }
          }
        }

        function appendApprovalCard({ agentId, agentName, effectId, kind, input }) {
          const card = document.createElement("div");
          card.className = "approval-card";
          card.dataset.effectId = effectId || "";
          const title = document.createElement("div");
          title.className = "approval-title";
          title.textContent = "Approval required (" + agentName + ") — " + kind + " [" + effectId + "]";
          const pre = document.createElement("pre");
          pre.className = "approval-pre";
          pre.textContent = JSON.stringify(input || {}, null, 2);
          const actions = document.createElement("div");
          actions.className = "approval-actions";

          if (state.isOperator) {
            const okBtn = document.createElement("button");
            okBtn.className = "ok";
            okBtn.textContent = "Approve";
            const denyBtn = document.createElement("button");
            denyBtn.className = "danger";
            denyBtn.textContent = "Deny";
            const statusSpan = document.createElement("span");
            statusSpan.className = "approval-status";
            statusSpan.style.cssText = "font-size:12px;color:var(--muted)";

            const decide = async (decision) => {
              okBtn.disabled = true;
              denyBtn.disabled = true;
              statusSpan.textContent = "Sending…";
              const res = await api("POST", "/v0/agents/" + encodeURIComponent(agentId) + "/approvals/" + encodeURIComponent(effectId), { decision });
              if (res.data.ok) {
                statusSpan.textContent = "Resolved: " + decision;
                refreshDashboard();
              } else {
                okBtn.disabled = false;
                denyBtn.disabled = false;
                statusSpan.textContent = "Error: " + (res.data.error || "failed");
              }
            };
            okBtn.onclick = () => decide("allow_once");
            denyBtn.onclick = () => decide("deny");
            actions.append(okBtn, denyBtn, statusSpan);
          } else {
            const note = document.createElement("span");
            note.className = "approval-status";
            note.style.cssText = "font-size:12px;color:var(--muted)";
            note.textContent = "Waiting for an operator principal to approve or deny.";
            actions.appendChild(note);
          }
          card.append(title, pre, actions);
          $("messages").appendChild(card);
          scrollBottom();
        }

        function handleLiveFrame(frame) {
          if (state.view !== "chat" || !state.active) return;

          if (frame.type === "channel.event" && state.active.type === "channel" && frame.channel_id === state.active.id) {
            // Deduplicate persisted messages when replay overlaps live subscription
            if (frame.persisted && frame.seq && frame.seq <= state.lastSeq) return;
            switch (frame.kind) {
              case "channel.message":
                if (frame.sender_type === "agent") clearStreamForAgent(frame.sender_id);
                appendMessage({
                  sender: frame.sender_name || frame.sender_id,
                  senderType: frame.sender_type,
                  text: (frame.body && frame.body.text) || "",
                  ts: frame.ts_ms,
                  seq: frame.seq
                });
                break;
              case "channel.stream.delta":
                if (frame.payload && typeof frame.payload.delta === "string") {
                  appendStreamDelta(frame.agent_id + ":" + (frame.payload.stream_id || ""), frame.agent_name || frame.agent_id, frame.payload.delta);
                }
                break;
              case "channel.stream.end":
                if (frame.payload && frame.payload.stream_id) {
                  const key = frame.agent_id + ":" + frame.payload.stream_id;
                  const entry = state.streams.get(key);
                  if (entry) { entry.el.remove(); state.streams.delete(key); }
                } else {
                  clearStreamForAgent(frame.agent_id);
                }
                break;
              case "channel.tool.started":
                appendTool("⚙ " + (frame.agent_name || frame.agent_id) + " running " + (frame.payload && frame.payload.kind) + "…");
                break;
              case "channel.tool.completed": {
                const p = frame.payload || {};
                const st = p.status || "ok";
                const icon = ["error", "denied", "cancelled"].includes(st) ? "✗ " : "✓ ";
                const extra = [
                  st,
                  p.row_count !== undefined ? p.row_count + " rows" : "",
                  p.duration_ms !== undefined ? p.duration_ms + "ms" : "",
                  p.reason ? "(" + p.reason + ")" : ""
                ].filter(Boolean).join(" ");
                appendTool(icon + (frame.agent_name || frame.agent_id) + " " + (p.kind || "tool") + " → " + extra);
                break;
              }
              case "channel.approval.requested":
                appendApprovalCard({
                  agentId: frame.agent_id,
                  agentName: frame.agent_name || frame.agent_id,
                  effectId: frame.payload && frame.payload.effect_id,
                  kind: frame.payload && frame.payload.kind,
                  input: frame.payload && frame.payload.input
                });
                break;
              case "channel.approval.resolved":
                markApprovalCardResolved(frame.payload && frame.payload.effect_id, frame.payload && frame.payload.decision);
                appendTool("✓ Approval " + (frame.payload && frame.payload.effect_id) + " → " + (frame.payload && frame.payload.decision));
                break;
              case "channel.member.joined":
                appendMessage({ sender: "system", senderType: "system", text: (frame.display_name || frame.member_id) + " joined the channel", ts: frame.ts_ms });
                refreshDashboard();
                break;
              case "channel.member.left":
                appendMessage({ sender: "system", senderType: "system", text: frame.member_id + " left the channel", ts: frame.ts_ms });
                refreshDashboard();
                break;
            }
            return;
          }

          if (frame.type === "event" && state.active.type === "agent" && frame.agent_id === state.active.id) {
            if (frame.persisted && frame.seq && frame.seq <= state.lastSeq) return;
            if (frame.persisted && frame.seq && frame.seq > state.lastSeq) state.lastSeq = frame.seq;
            const p = frame.payload || {};
            if (frame.kind === "stream.delta" && typeof p.delta === "string") {
              appendStreamDelta(frame.agent_id, state.active.name, p.delta);
            } else if (frame.kind === "stream.end") {
              clearStreamForAgent(frame.agent_id);
            } else if (frame.kind === "chat.message") {
              clearStreamForAgent(frame.agent_id);
              const text = (p.body && p.body.text) || p.text || "";
              appendMessage({ sender: state.active.name, senderType: "agent", text, ts: frame.ts_ms, seq: frame.seq });
            } else if (frame.kind === "message.received" && p.kind === "chat.message") {
              const text = (p.body && p.body.text) || "";
              appendMessage({ sender: p.from || "user", senderType: "human", text, ts: frame.ts_ms, seq: frame.seq });
            } else if (frame.kind === "effect.started" && !["llm.invoke", "send_message", "emit_event"].includes(p.kind)) {
              const label = p.kind === "tool.invoke" && p.package ? ("tool:" + p.package) : p.kind;
              appendTool("⚙ running " + label + "…");
            } else if (frame.kind === "effect.completed" && !["llm.invoke", "send_message", "emit_event"].includes(p.kind)) {
              const st = p.status || "ok";
              const icon = ["error", "denied", "cancelled"].includes(st) ? "✗ " : "✓ ";
              const label = p.package
                ? ((p.package_kind === "skill" ? "skill:" : "tool:") + p.package + (p.package_version ? "@" + p.package_version : ""))
                : p.kind;
              appendTool(icon + label + " → " + st + (p.reason ? " (" + p.reason + ")" : ""));
            } else if (frame.kind === "approval.requested") {
              appendApprovalCard({ agentId: frame.agent_id, agentName: state.active.name, effectId: p.effect_id, kind: p.kind, input: p.input });
            } else if (frame.kind === "approval.resolved") {
              markApprovalCardResolved(p.effect_id, p.decision);
              appendTool("✓ Approval " + (p.effect_id || "") + " → " + (p.decision || ""));
            }
          }
        }

        async function sendMessage() {
          const inp = $("msg-input");
          const text = inp.value.trim();
          if (!text || !state.active) return;
          inp.value = "";
          if (state.active.type === "channel") {
            const res = await api("POST", "/v0/channels/" + encodeURIComponent(state.active.id) + "/messages", { text });
            if (!res.data.ok) appendMessage({ sender: "error", senderType: "system", text: "Failed to post: " + res.data.error });
          } else {
            const res = await api("POST", "/v0/agents/" + encodeURIComponent(state.active.id) + "/messages", { text });
            if (!res.data.ok) appendMessage({ sender: "error", senderType: "system", text: "Failed to send: " + res.data.error });
          }
        }

        // -- MODALS --

        function openNewChannelModal() {
          $("ch-error").textContent = "";
          $("ch-name").value = "";
          $("ch-topic").value = "";
          const box = $("ch-agents-checks");
          box.textContent = "";
          for (const ag of state.agents) {
            const label = document.createElement("label");
            label.className = "check-pill";
            const cb = document.createElement("input");
            cb.type = "checkbox";
            cb.value = ag.agent_id;
            const sp = document.createElement("span");
            sp.textContent = ag.name || ag.agent_id;
            label.append(cb, sp);
            box.appendChild(label);
          }
          $("modal-channel").classList.add("open");
          $("ch-name").focus();
        }

        function openInviteModal(channelId) {
          state.inviteTargetChannelId = channelId || (state.active && state.active.type === "channel" ? state.active.id : null);
          if (!state.inviteTargetChannelId) return;
          $("inv-error").textContent = "";
          $("inv-member").value = "";
          $("modal-invite").classList.add("open");
          $("inv-member").focus();
        }

        function openAssignChannelModal(ag) {
          state.assignAgentId = ag.agent_id;
          $("assign-title").textContent = "Add @" + (ag.name || ag.agent_id) + " to Channel";
          $("assign-error").textContent = "";
          const sel = $("assign-channel");
          sel.textContent = "";
          for (const ch of state.channels) {
            const opt = document.createElement("option");
            opt.value = ch.channel_id;
            opt.textContent = (ch.visibility === "private" ? "🔒 " : "#") + ch.name;
            sel.appendChild(opt);
          }
          $("modal-assign").classList.add("open");
        }

        function openNewAgentModal() {
          $("ag-error").textContent = "";
          $("ag-name").value = "";
          $("ag-prompt").value = "";
          $("modal-agent").classList.add("open");
          $("ag-name").focus();
        }

        // -- AUTH & BOOTSTRAP --

        async function authenticate(token) {
          state.token = token.trim();
          const res = await api("GET", "/v0/ping");
          if (!res.data.ok) {
            state.token = "";
            sessionStorage.removeItem("ox_token");
            throw new Error(res.data.error || "unauthorized");
          }
          sessionStorage.setItem("ox_token", state.token);
          state.principal = res.data.principal || "";
          state.isOperator = state.principal.startsWith("operator:");
          $("principal-name").textContent = state.principal || "member";
          $("principal-role").textContent = state.isOperator ? "Operator (admin + approvals)" : "Member (channels only)";

          const opDisplay = state.isOperator ? "inline-block" : "none";
          $("btn-new-channel").style.display = opDisplay;
          $("btn-new-agent").style.display = opDisplay;
          $("ov-btn-new-channel").style.display = opDisplay;
          $("ov-btn-new-agent").style.display = opDisplay;
          $("agents-section").style.display = state.isOperator ? "block" : "none";
          $("nav-packages").style.display = state.isOperator ? "flex" : "none";
          $("mnav-packages").style.display = opDisplay;
          $("nav-admin").style.display = state.isOperator ? "flex" : "none";
          $("mnav-admin").style.display = opDisplay;

          $("login-view").style.display = "none";
          $("app").style.display = "grid";
          connectWs();
          setView("overview");
          if (state.isOperator) refreshPackages();
        }

        function logout() {
          sessionStorage.removeItem("ox_token");
          state.token = "";
          if (state.adminTimer) clearInterval(state.adminTimer);
          if (state.ws) { try { state.ws.close(); } catch (_) {} }
          location.reload();
        }

        $("login-form").onsubmit = async (e) => {
          e.preventDefault();
          $("login-error").textContent = "";
          try {
            await authenticate($("token-input").value);
          } catch (err) {
            $("login-error").textContent = "Authentication failed: " + err.message;
          }
        };

        $("btn-logout").onclick = logout;
        $("mnav-logout").onclick = logout;
        $("nav-overview").onclick = () => { unsubscribeCurrent(); setView("overview"); };
        $("mnav-overview").onclick = () => { unsubscribeCurrent(); setView("overview"); };
        $("btn-back-overview").onclick = () => { unsubscribeCurrent(); setView("overview"); };
        $("nav-packages").onclick = () => { unsubscribeCurrent(); setView("packages"); };
        $("mnav-packages").onclick = () => { unsubscribeCurrent(); setView("packages"); };
        $("nav-admin").onclick = () => { unsubscribeCurrent(); setView("admin"); };
        $("mnav-admin").onclick = () => { unsubscribeCurrent(); setView("admin"); };
        $("ov-btn-refresh").onclick = refreshDashboard;
        $("overview-filter").oninput = renderOverview;
        $("pkg-btn-refresh").onclick = refreshPackages;
        $("pkg-filter").oninput = renderPackagesView;
        $("pkg-btn-publish").onclick = openPublishPackageModal;
        $("pkg-btn-attach").onclick = () => openAttachPackageModal(null, null);
        $("pub-kind").onchange = syncPublishFormFields;
        $("pub-runtime").onchange = syncPublishFormFields;
        $("att-agent").onchange = populateAttachVersionOptions;
        $("att-pkg").onchange = populateAttachVersionOptions;
        $("adm-btn-refresh").onclick = refreshAdminMetrics;
        $("adm-autorefresh").onchange = manageAdminPolling;

        $("form-publish-pkg").onsubmit = async (e) => {
          e.preventDefault();
          $("pub-error").textContent = "";
          const submitBtn = $("form-publish-pkg").querySelector('button[type="submit"]');
          const kind = $("pub-kind").value;
          const aliases = $("pub-aliases").value.split(",").map((s) => s.trim()).filter(Boolean);
          const payload = {
            kind,
            name: $("pub-name").value.trim(),
            version: $("pub-version").value.trim(),
            description: $("pub-desc").value.trim(),
            aliases
          };
          if (kind === "skill") {
            payload.instructions = $("pub-instructions").value;
          } else {
            const rt = $("pub-runtime").value;
            payload.runtime = rt;
            try {
              payload.parameters = JSON.parse($("pub-schema").value || "{}");
            } catch (_) {
              $("pub-error").textContent = "Invalid parameters JSON Schema";
              return;
            }
            if (["js", "cpp", "c"].includes(rt)) {
              payload.code = $("pub-code").value;
            } else if (rt === "wasm") {
              payload.wasm_b64 = $("pub-wasm-b64").value.trim();
            } else if (rt === "http") {
              payload.http = {
                method: $("pub-http-method").value,
                url: $("pub-http-url").value.trim(),
                auth_env: $("pub-http-auth-env").value.trim()
              };
            }
          }
          submitBtn.disabled = true;
          try {
            const res = await api("POST", "/v0/packages", payload);
            if (!res.data.ok) {
              $("pub-error").textContent = res.data.error || "publish_failed";
              return;
            }
            $("modal-publish-pkg").classList.remove("open");
            await refreshPackages();
          } finally {
            submitBtn.disabled = false;
          }
        };

        $("form-attach-pkg").onsubmit = async (e) => {
          e.preventDefault();
          $("att-error").textContent = "";
          const agentId = ($("att-agent").value || "").trim();
          const pkgKey = ($("att-pkg").value || "").trim();
          const [kind, name] = pkgKey.split(":", 2);
          const version = ($("att-version").value || "").trim();
          if (!agentId || !kind || !name || !version) {
            $("att-error").textContent = "Select a bot, package, and version or alias.";
            return;
          }
          const submitBtn = $("att-submit-btn");
          submitBtn.disabled = true;
          try {
            const res = await api("POST", "/v0/agents/" + encodeURIComponent(agentId) + "/packages", {
              kind,
              name,
              version,
              require_approval: kind === "tool" && $("att-approval").checked
            });
            if (!res.data.ok) {
              $("att-error").textContent = res.data.error || "attach_failed";
              return;
            }
            $("modal-attach-pkg").classList.remove("open");
            await refreshPackages();
          } finally {
            submitBtn.disabled = false;
          }
        };

        $("btn-send").onclick = sendMessage;
        $("msg-input").addEventListener("keydown", (e) => {
          if (e.key === "Enter" && !e.shiftKey) {
            e.preventDefault();
            sendMessage();
          }
        });

        document.querySelectorAll("[data-close]").forEach((btn) => {
          btn.onclick = () => $(btn.dataset.close).classList.remove("open");
        });

        $("btn-new-channel").onclick = openNewChannelModal;
        $("ov-btn-new-channel").onclick = openNewChannelModal;
        $("btn-invite").onclick = () => openInviteModal();
        $("btn-new-agent").onclick = openNewAgentModal;
        $("ov-btn-new-agent").onclick = openNewAgentModal;

        $("form-channel").onsubmit = async (e) => {
          e.preventDefault();
          $("ch-error").textContent = "";
          const trig = $("ch-trigger").value || "auto";
          const agents = Array.from($("ch-agents-checks").querySelectorAll("input:checked")).map((cb) => ({
            id: cb.value,
            trigger_mode: trig
          }));
          const res = await api("POST", "/v0/channels", {
            name: $("ch-name").value.trim(),
            topic: $("ch-topic").value.trim(),
            visibility: $("ch-vis").value,
            agents
          });
          if (!res.data.ok) {
            $("ch-error").textContent = res.data.error || "failed";
            return;
          }
          $("modal-channel").classList.remove("open");
          await refreshDashboard();
          const created = state.channels.find((c) => c.channel_id === res.data.channel.channel_id) || res.data.channel;
          selectChannel(created);
        };

        $("form-invite").onsubmit = async (e) => {
          e.preventDefault();
          if (!state.inviteTargetChannelId) return;
          $("inv-error").textContent = "";
          const res = await api("POST", "/v0/channels/" + encodeURIComponent(state.inviteTargetChannelId) + "/members", {
            member: $("inv-member").value.trim(),
            trigger_mode: $("inv-trigger").value
          });
          if (!res.data.ok) {
            $("inv-error").textContent = res.data.error || "failed";
            return;
          }
          $("modal-invite").classList.remove("open");
          await refreshDashboard();
        };

        $("form-assign").onsubmit = async (e) => {
          e.preventDefault();
          if (!state.assignAgentId) return;
          $("assign-error").textContent = "";
          const chId = $("assign-channel").value;
          const res = await api("POST", "/v0/channels/" + encodeURIComponent(chId) + "/members", {
            member: state.assignAgentId,
            trigger_mode: $("assign-trigger").value
          });
          if (!res.data.ok) {
            $("assign-error").textContent = res.data.error || "failed";
            return;
          }
          $("modal-assign").classList.remove("open");
          await refreshDashboard();
        };

        $("form-agent").onsubmit = async (e) => {
          e.preventDefault();
          $("ag-error").textContent = "";
          const body = { name: $("ag-name").value.trim(), preset: $("ag-preset").value };
          const prompt = $("ag-prompt").value.trim();
          if (prompt) body.prompt = prompt;
          const res = await api("POST", "/v0/agents", body);
          if (!res.data.ok) {
            $("ag-error").textContent = res.data.error || "failed";
            return;
          }
          $("modal-agent").classList.remove("open");
          await refreshDashboard();
        };

        if (state.token) {
          authenticate(state.token).catch(() => {});
        }
      })();
      </script>
    </body>
    </html>
    """
  end
end
