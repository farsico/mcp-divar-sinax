const CORS = {
  "access-control-allow-origin": "*",
  "access-control-allow-headers": "content-type,accept",
  "access-control-allow-methods": "GET,POST,OPTIONS"
};

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", ...CORS }
  });
}

function sse(data, status = 200) {
  return new Response(`data: ${JSON.stringify(data)}\n\n`, {
    status,
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache",
      ...CORS
    }
  });
}

const tools = [
  {
    name: "search_ads",
    description: "Search public Divar listings by query and city slug.",
    inputSchema: {
      type: "object",
      properties: {
        query: { type: "string" },
        city: { type: "string", default: "tehran" },
        limit: { type: "integer", minimum: 1, maximum: 30, default: 10 }
      },
      required: ["query"]
    },
    annotations: { readOnlyHint: true }
  },
  {
    name: "ad_details",
    description: "Fetch public details for a Divar ad token.",
    inputSchema: {
      type: "object",
      properties: { token: { type: "string" } },
      required: ["token"]
    },
    annotations: { readOnlyHint: true }
  },
  {
    name: "health_check",
    description: "Check upstream Divar API health.",
    inputSchema: { type: "object", properties: {} },
    annotations: { readOnlyHint: true }
  }
];

async function divarFetch(url, init = {}) {
  try {
    const r = await fetch(url, {
      ...init,
      headers: {
        "user-agent": "Mozilla/5.0",
        "accept": "application/json",
        ...(init.headers || {})
      }
    });
    const txt = await r.text();
    if (!r.ok) return { ok: false, status: r.status, error: txt.slice(0, 300) };
    try {
      return { ok: true, status: r.status, data: JSON.parse(txt) };
    } catch {
      return { ok: false, status: r.status, error: "Invalid JSON from upstream" };
    }
  } catch (e) {
    return { ok: false, status: 0, error: String(e) };
  }
}

function collectPosts(x) {
  const a = [];
  const walk = (v) => {
    if (!v) return;
    if (Array.isArray(v)) {
      for (const i of v) walk(i);
      return;
    }
    if (typeof v !== "object") return;
    if (v.data?.token && v.data?.title) a.push(v.data);
    for (const k of Object.keys(v)) walk(v[k]);
  };
  walk(x);
  return a;
}

function pdigits(s) {
  return s.replace(/[۰-۹]/g, c => String("۰۱۲۳۴۵۶۷۸۹".indexOf(c)));
}

function normalizePost(p) {
  const token = p.token || p.action?.payload?.token;
  const title = p.title || p.web_image?.alt || null;
  let price = null;
  for (const v of [p.middle_description_text, p.description, p.top_description_text, p.price]) {
    if (typeof v === "string") {
      const d = pdigits(v).replace(/[^0-9]/g, "");
      const n = Number(d);
      if (Number.isFinite(n) && n > 1000) {
        price = n;
        break;
      }
    }
  }
  return {
    token,
    title,
    price_toman: price,
    url: token ? `https://divar.ir/v/${token}` : null
  };
}

async function searchAds(args) {
  const city = encodeURIComponent(args.city || "tehran");
  const q = encodeURIComponent(args.query);
  const r = await divarFetch(`https://api.divar.ir/v8/web-search/${city}?query=${q}`);
  if (!r.ok) return { upstream_error: true, status: r.status, message: r.error, items: [] };

  const items = collectPosts(r.data)
    .map(normalizePost)
    .filter(x => x.token)
    .slice(0, args.limit || 10);

  return { query: args.query, city: args.city || "tehran", count: items.length, items };
}

async function adDetails(args) {
  const r = await divarFetch(`https://api.divar.ir/v8/posts-v2/web/${encodeURIComponent(args.token)}`);
  if (!r.ok) {
    return {
      upstream_error: true,
      status: r.status,
      message: r.error,
      token: args.token,
      url: `https://divar.ir/v/${args.token}`
    };
  }

  return {
    token: args.token,
    title: r.data?.seo?.title || r.data?.title || null,
    description: r.data?.seo?.description || r.data?.description || null,
    url: `https://divar.ir/v/${args.token}`,
    data: r.data
  };
}

async function callTool(name, args) {
  if (name === "search_ads") return searchAds(args);
  if (name === "ad_details") return adDetails(args);
  if (name === "health_check") {
    const r = await divarFetch("https://api.divar.ir/v8/web-search/tehran?query=test");
    return { upstream_ok: r.ok, status: r.status, error: r.ok ? null : r.error };
  }
  return { error: `Unknown tool: ${name}`, available: tools.map(x => x.name) };
}

export default {
  async fetch(req) {
    const u = new URL(req.url);

    if (req.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS });
    }

    if (req.method === "GET" && u.pathname === "/health") {
      const r = await divarFetch("https://api.divar.ir/v8/web-search/tehran?query=test");
      return json({
        ok: true,
        service: "mcp-divar-sinax",
        version: "1.0.0",
        upstream: {
          ok: r.ok,
          status: r.status,
          error: r.ok ? null : r.error
        }
      });
    }

    if (req.method !== "POST" || u.pathname !== "/mcp") {
      return json({
        ok: true,
        service: "mcp-divar-sinax",
        mcp: "/mcp",
        health: "/health"
      });
    }

    let body;
    try {
      body = await req.json();
    } catch {
      return json({
        jsonrpc: "2.0",
        error: { code: -32700, message: "Parse error" },
        id: null
      }, 400);
    }

    const { id = null, method, params = {} } = body;

    if (method === "initialize") {
      return sse({
        jsonrpc: "2.0",
        id,
        result: {
          protocolVersion: "2024-11-05",
          capabilities: { tools: {} },
          serverInfo: { name: "mcp-divar-sinax", version: "1.0.0" }
        }
      });
    }

    if (method === "notifications/initialized") {
      return new Response(null, { status: 202, headers: CORS });
    }

    if (method === "tools/list") {
      return sse({ jsonrpc: "2.0", id, result: { tools } });
    }

    if (method === "tools/call") {
      const out = await callTool(params.name, params.arguments || {});
      return sse({
        jsonrpc: "2.0",
        id,
        result: {
          content: [{ type: "text", text: JSON.stringify(out) }],
          isError: Boolean(out.error)
        }
      });
    }

    return sse({
      jsonrpc: "2.0",
      id,
      error: { code: -32601, message: "Method not found" }
    });
  }
};
