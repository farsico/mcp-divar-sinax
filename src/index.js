const CORS = {
  "access-control-allow-origin": "*",
  "access-control-allow-headers": "content-type,accept",
  "access-control-allow-methods": "GET,POST,OPTIONS"
};

const VERSION = "1.2.0";
const SEARCH_TTL = 600;
const DETAIL_TTL = 1800;
const HEALTH_TTL = 60;
const MIN_UPSTREAM_GAP_MS = 1200;
const MAX_RETRIES = 2;
const CIRCUIT_THRESHOLD = 3;
const CIRCUIT_OPEN_MS = 60000;

let lastUpstreamAt = 0;
let consecutiveFailures = 0;
let circuitOpenUntil = 0;
const inflight = new Map();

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
    description: "Check upstream Divar API health with a short cache.",
    inputSchema: { type: "object", properties: {} },
    annotations: { readOnlyHint: true }
  }
];

const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));

function retryableStatus(status) {
  return status === 429 || status === 500 || status === 502 || status === 503 || status === 504;
}

function safeRetryAfter(value) {
  if (!value) return 0;
  const seconds = Number(value);
  if (Number.isFinite(seconds)) return Math.min(Math.max(seconds * 1000, 0), 8000);
  const date = Date.parse(value);
  if (Number.isFinite(date)) return Math.min(Math.max(date - Date.now(), 0), 8000);
  return 0;
}

async function paceUpstream() {
  const elapsed = Date.now() - lastUpstreamAt;
  const wait = MIN_UPSTREAM_GAP_MS - elapsed;
  if (wait > 0) await sleep(wait);
  lastUpstreamAt = Date.now();
}

function sanitizedClone(value) {
  if (Array.isArray(value)) return value.map(sanitizedClone);
  if (!value || typeof value !== "object") return value;

  const out = {};
  for (const [key, val] of Object.entries(value)) {
    if (/phone|mobile|contact_number|contactNumber|phone_number|chat/i.test(key)) continue;
    out[key] = sanitizedClone(val);
  }
  return out;
}

async function cacheGet(key) {
  try {
    const hit = await caches.default.match(new Request(key));
    if (!hit) return null;
    const data = await hit.json();
    return { ...data, cache_hit: true };
  } catch {
    return null;
  }
}

async function cachePut(key, value, ttl) {
  try {
    const response = new Response(JSON.stringify(value), {
      headers: {
        "content-type": "application/json; charset=utf-8",
        "cache-control": `public, max-age=${ttl}`
      }
    });
    await caches.default.put(new Request(key), response);
  } catch {
    // Cache failure must never break the MCP request.
  }
}

async function upstreamOnce(url, init = {}) {
  await paceUpstream();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 12000);

  try {
    const response = await fetch(url, {
      ...init,
      signal: controller.signal,
      headers: {
        accept: "application/json",
        ...(init.headers || {})
      }
    });

    const text = await response.text();
    return {
      ok: response.ok,
      status: response.status,
      retryAfter: response.headers.get("retry-after"),
      text
    };
  } catch (error) {
    return { ok: false, status: 0, retryAfter: null, text: String(error) };
  } finally {
    clearTimeout(timer);
  }
}

async function fetchAndParse(url) {
  if (Date.now() < circuitOpenUntil) {
    return {
      ok: false,
      status: 503,
      error: "Upstream circuit breaker is open; retry later.",
      circuit_open: true,
      retry_after_ms: circuitOpenUntil - Date.now()
    };
  }

  let last = null;
  for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
    last = await upstreamOnce(url);

    if (last.ok) {
      consecutiveFailures = 0;
      try {
        return { ok: true, status: last.status, data: JSON.parse(last.text) };
      } catch {
        return { ok: false, status: last.status, error: "Invalid JSON from upstream" };
      }
    }

    if (!retryableStatus(last.status) || attempt === MAX_RETRIES) break;

    const retryAfter = safeRetryAfter(last.retryAfter);
    const exponential = Math.min(1500 * (2 ** attempt), 6000);
    const jitter = Math.floor(Math.random() * 350);
    await sleep(Math.max(retryAfter, exponential + jitter));
  }

  consecutiveFailures++;
  if (consecutiveFailures >= CIRCUIT_THRESHOLD) {
    circuitOpenUntil = Date.now() + CIRCUIT_OPEN_MS;
  }

  return {
    ok: false,
    status: last?.status || 0,
    error: String(last?.text || "Upstream request failed").slice(0, 300),
    retryable: retryableStatus(last?.status || 0),
    circuit_open: Date.now() < circuitOpenUntil
  };
}

async function protectedDivarFetch(url, { ttl, cacheNamespace }) {
  const cacheKey = `https://cache.local/${cacheNamespace}/${encodeURIComponent(url)}`;
  const cached = await cacheGet(cacheKey);
  if (cached) return cached;

  if (inflight.has(cacheKey)) {
    const shared = await inflight.get(cacheKey);
    return { ...shared, coalesced: true };
  }

  const promise = (async () => {
    const result = await fetchAndParse(url);
    if (result.ok) {
      const stored = { ...result, cache_hit: false };
      await cachePut(cacheKey, stored, ttl);
      return stored;
    }
    return result;
  })();

  inflight.set(cacheKey, promise);
  try {
    return await promise;
  } finally {
    inflight.delete(cacheKey);
  }
}


function extractPreloadedState(html) {
  const m = html.match(/window\.__PRELOADED_STATE__\s*=\s*(\{[\s\S]*?\});\s*<\/script>/);
  if (!m) return null;
  try { return JSON.parse(m[1]); } catch { return null; }
}

function postsFromPreloaded(state) {
  const out = [];
  const seen = new Set();
  const widgets = state?.nb?.listWidgets || [];
  for (const w of widgets) {
    const d = w?.data?.dto?.data;
    const token = d?.token || d?.action?.payload?.token;
    if (!token || seen.has(token)) continue;
    seen.add(token);
    out.push({
      token,
      title: d?.title || d?.action?.payload?.web_info?.title || null,
      middle_description_text: d?.middle_description_text || null,
      top_description_text: d?.top_description_text || null,
      bottom_description_text: d?.bottom_description_text || null
    });
  }
  return out;
}

async function protectedPublicSearch(query, cityValue) {
  const url = `https://divar.ir/s/${encodeURIComponent(cityValue)}?q=${encodeURIComponent(query)}`;
  const cacheKey = `https://cache.local/public-search/${encodeURIComponent(url)}`;
  const cached = await cacheGet(cacheKey);
  if (cached) return cached;

  if (inflight.has(cacheKey)) {
    const shared = await inflight.get(cacheKey);
    return { ...shared, coalesced: true };
  }

  const promise = (async () => {
    if (Date.now() < circuitOpenUntil) {
      return { ok: false, status: 503, error: "Upstream circuit breaker is open; retry later.", circuit_open: true };
    }

    let last = null;
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
      last = await upstreamOnce(url, { headers: { accept: "text/html,application/xhtml+xml" } });
      if (last.ok) {
        consecutiveFailures = 0;
        const state = extractPreloadedState(last.text);
        if (!state) return { ok: false, status: 502, error: "Could not parse Divar public search page" };
        const result = { ok: true, status: last.status, data: state, cache_hit: false };
        await cachePut(cacheKey, result, SEARCH_TTL);
        return result;
      }
      if (!retryableStatus(last.status) || attempt === MAX_RETRIES) break;
      const retryAfter = safeRetryAfter(last.retryAfter);
      const exponential = Math.min(1500 * (2 ** attempt), 6000);
      const jitter = Math.floor(Math.random() * 350);
      await sleep(Math.max(retryAfter, exponential + jitter));
    }

    consecutiveFailures++;
    if (consecutiveFailures >= CIRCUIT_THRESHOLD) circuitOpenUntil = Date.now() + CIRCUIT_OPEN_MS;
    return { ok: false, status: last?.status || 0, error: String(last?.text || "Public search failed").slice(0, 300) };
  })();

  inflight.set(cacheKey, promise);
  try { return await promise; } finally { inflight.delete(cacheKey); }
}

function collectPosts(x) {
  const a = [];
  const seen = new Set();

  const walk = (v) => {
    if (!v) return;
    if (Array.isArray(v)) {
      for (const i of v) walk(i);
      return;
    }
    if (typeof v !== "object") return;

    const token = v.data?.token || v.data?.action?.payload?.token;
    if (token && v.data?.title && !seen.has(token)) {
      seen.add(token);
      a.push(v.data);
    }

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
  const query = String(args.query || "").trim();
  if (!query) return { error: "query is required", items: [] };

  const cityValue = String(args.city || "tehran").trim();
  const limit = Math.max(1, Math.min(Number(args.limit) || 10, 30));
  const city = encodeURIComponent(cityValue);
  const q = encodeURIComponent(query);

  const r = await protectedDivarFetch(
    `https://api.divar.ir/v8/web-search/${city}?query=${q}`,
    { ttl: SEARCH_TTL, cacheNamespace: "search" }
  );

  let items = [];
  let source = "api";
  let cacheHit = Boolean(r.cache_hit);
  let coalesced = Boolean(r.coalesced);

  if (r.ok) {
    items = collectPosts(r.data).map(normalizePost).filter(x => x.token);
  }

  if (!r.ok || items.length === 0) {
    const pub = await protectedPublicSearch(query, cityValue);
    if (pub.ok) {
      source = "public-page";
      cacheHit = Boolean(pub.cache_hit);
      coalesced = Boolean(pub.coalesced);
      items = postsFromPreloaded(pub.data).map(normalizePost).filter(x => x.token);
    } else if (!r.ok) {
      return {
        upstream_error: true,
        status: pub.status || r.status,
        message: pub.error || r.error,
        retryable: Boolean(r.retryable),
        circuit_open: Boolean(pub.circuit_open || r.circuit_open),
        items: []
      };
    }
  }

  items = items.slice(0, limit);

  return {
    query,
    city: cityValue,
    count: items.length,
    source,
    cache_hit: cacheHit,
    coalesced,
    items
  };
}

async function adDetails(args) {
  const token = String(args.token || "").trim();
  if (!token) return { error: "token is required" };

  const r = await protectedDivarFetch(
    `https://api.divar.ir/v8/posts-v2/web/${encodeURIComponent(token)}`,
    { ttl: DETAIL_TTL, cacheNamespace: "detail" }
  );

  if (!r.ok) {
    return {
      upstream_error: true,
      status: r.status,
      message: r.error,
      retryable: Boolean(r.retryable),
      circuit_open: Boolean(r.circuit_open),
      token,
      url: `https://divar.ir/v/${token}`
    };
  }

  const clean = sanitizedClone(r.data);
  return {
    token,
    title: clean?.seo?.title || clean?.title || null,
    description: clean?.seo?.description || clean?.description || null,
    url: `https://divar.ir/v/${token}`,
    cache_hit: Boolean(r.cache_hit),
    coalesced: Boolean(r.coalesced),
    data: clean
  };
}

async function healthCheck() {
  const r = await protectedDivarFetch(
    "https://api.divar.ir/v8/web-search/tehran?query=test",
    { ttl: HEALTH_TTL, cacheNamespace: "health" }
  );

  return {
    upstream_ok: r.ok,
    status: r.status,
    error: r.ok ? null : r.error,
    cache_hit: Boolean(r.cache_hit),
    circuit_open: Boolean(r.circuit_open),
    protection: {
      min_gap_ms: MIN_UPSTREAM_GAP_MS,
      max_retries: MAX_RETRIES,
      circuit_threshold: CIRCUIT_THRESHOLD,
      circuit_open_ms: CIRCUIT_OPEN_MS,
      search_cache_seconds: SEARCH_TTL,
      detail_cache_seconds: DETAIL_TTL
    }
  };
}

async function callTool(name, args) {
  if (name === "search_ads") return searchAds(args);
  if (name === "ad_details") return adDetails(args);
  if (name === "health_check") return healthCheck();
  return { error: `Unknown tool: ${name}`, available: tools.map(x => x.name) };
}

export default {
  async fetch(req) {
    const u = new URL(req.url);

    if (req.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: CORS });
    }

    if (req.method === "GET" && u.pathname === "/health") {
      const upstream = await healthCheck();
      return json({
        ok: true,
        service: "mcp-divar-sinax",
        version: VERSION,
        upstream
      });
    }

    if (req.method !== "POST" || u.pathname !== "/mcp") {
      return json({
        ok: true,
        service: "mcp-divar-sinax",
        version: VERSION,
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
          serverInfo: { name: "mcp-divar-sinax", version: VERSION }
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
