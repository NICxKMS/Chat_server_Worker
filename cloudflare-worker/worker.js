import { loadConfig } from "../shared/config.js";
import { createProviderFactory } from "../shared/providers/factory.js";
import { createChatController } from "../shared/controllers/chat.js";
import { createModelController } from "../shared/controllers/models.js";

// Hoisted encoder and lazy-initialized singletons to reduce per-request overhead
const encoder = new TextEncoder();
let _initialized = false;
let _config = null;
let _factory = null;
let _chat = null;
let _models = null;

function init(env) {
  if (_initialized) return;
  _config = loadConfig(env);
  _factory = createProviderFactory(_config);
  _chat = createChatController(_factory, undefined, env);
  _models = createModelController(_factory, undefined, env);
  _initialized = true;
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    const cors = (req) => {
      const origin = req.headers.get("Origin") || "*";
      return {
        "Access-Control-Allow-Origin": origin,
        "Vary": "Origin",
        "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, Authorization, Accept, Cache-Control, Connection, X-Requested-With",
      };
    };

    // Fast-path CORS preflight without heavy initialization
    if (request.method === "OPTIONS") {
      const origin = request.headers.get("Origin") || "*";
      const reqMethod = request.headers.get("Access-Control-Request-Method") || "GET,POST,OPTIONS";
      const reqHeaders = request.headers.get("Access-Control-Request-Headers") || "Content-Type, Authorization";
      return new Response(null, {
        status: 204,
        headers: {
          "Access-Control-Allow-Origin": origin,
          "Access-Control-Allow-Methods": reqMethod,
          "Access-Control-Allow-Headers": reqHeaders,
          "Access-Control-Max-Age": "86400",
          "Vary": "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
        }
      });
    }

    const json = (status, payload, headers = {}) => new Response(JSON.stringify(payload), { status, headers: { "content-type": "application/json", ...cors(request), ...headers } });

    // Fast-path info endpoints before provider initialization
    if (request.method === "GET" && (url.pathname === "/api/health" || url.pathname === "/api/status")) {
      return json(200, { status: "ok", timestamp: new Date().toISOString() });
    }
    if (request.method === "GET" && url.pathname === "/api/ready") {
      return json(200, { ready: true, timestamp: new Date().toISOString() });
    }
    if (request.method === "GET" && url.pathname === "/api/version") {
      return json(200, { version: "2.0.0", environment: env.NODE_ENV || "development", timestamp: new Date().toISOString() });
    }
    if (request.method === "GET" && url.pathname === "/metrics") {
      return new Response("# metrics disabled on workers", { status: 200, headers: { "content-type": "text/plain", ...cors(request) } });
    }

    // Initialize config/providers only when needed
    init(env);

    if (request.method === "GET" && url.pathname === "/api/models") {
      return json(200, await _models.getAllModels());
    }
    if (request.method === "GET" && url.pathname === "/api/models/providers") {
      return json(200, await _models.getProviders());
    }
    if (request.method === "GET" && url.pathname === "/api/models/categories") {
      return json(200, await _models.getCategories());
    }
    // /api/models/:providerName
    if (request.method === "GET" && url.pathname.startsWith("/api/models/")) {
      const providerName = decodeURIComponent(url.pathname.replace("/api/models/", ""));
      if (providerName && !["providers","categories","classified","classified/criteria"].includes(providerName)) {
        const data = await _models.getProviderModels(providerName);
        return new Response(JSON.stringify(data), { status: data.error ? 404 : 200, headers: { "content-type": "application/json" } });
      }
    }
    if (request.method === "GET" && url.pathname === "/api/models/classified") {
      const data = await _models.getClassifiedModels();
      return json(data.error ? 501 : 200, data);
    }
    if (request.method === "POST" && url.pathname === "/api/models/classified/criteria") {
      const body = await request.json();
      const data = await _models.getClassifiedModelsWithCriteria(body);
      return json(data.error ? 501 : 200, data);
    }
    if (request.method === "POST" && url.pathname === "/api/chat/completions") {
      const body = await request.json();
      try {
        const data = await _chat.chatCompletion(body);
        return json(200, data, { "X-Request-ID": body.requestId || "" });
      } catch (e) {
        const payload = { error: { message: e?.message || "An unexpected error occurred.", code: e?.status || 500, type: e?.name || "ServerError" } };
        return json(200, payload, { "X-Request-ID": body.requestId || "" });
      }
    }
    if (request.method === "POST" && url.pathname === "/api/chat/stop") {
      const body = await request.json();
      const res = _chat.stopGeneration(body);
      return json(res.success ? 200 : 404, res);
    }
    if (request.method === "GET" && url.pathname === "/api/chat/capabilities") {
      return json(200, await _chat.getChatCapabilities());
    }
    if (request.method === "POST" && url.pathname === "/api/chat/stream") {
      const body = await request.json();
      if (!body.requestId) body.requestId = Math.random().toString(36).slice(2);
      const requestId = body.requestId;
      const HEARTBEAT_INTERVAL_MS = 15000;
      const TIMEOUT_DURATION_MS = 120000;
      let lastActivityTime = Date.now();
      const modelNormalized = (typeof body.model === "string" ? (body.model.includes("/") ? body.model.split("/")[1] : body.model) : undefined);
      const stream = new ReadableStream({
        start: async (controller) => {
          const write = (obj) => controller.enqueue(encoder.encode(`data: ${JSON.stringify(obj)}\n\n`));
          const interval = setInterval(() => {
            controller.enqueue(encoder.encode(`:heartbeat\n\n`));
            if ((Date.now() - lastActivityTime) > TIMEOUT_DURATION_MS) {
              _chat.stopGeneration({ requestId });
            }
          }, HEARTBEAT_INTERVAL_MS);
          try {
            for await (const chunk of _chat.chatCompletionStream(body)) {
              lastActivityTime = Date.now();
              if (!chunk) continue;
              const normalized = {
                id: chunk.id !== undefined ? chunk.id : undefined,
                model: chunk.model || modelNormalized,
                provider: chunk.provider || undefined,
                createdAt: chunk.createdAt !== undefined ? chunk.createdAt : undefined,
                content: typeof chunk.content === "string" ? chunk.content : (chunk.content ?? ""),
                usage: chunk.usage !== undefined ? chunk.usage : null,
                latency: typeof chunk.latency === "number" ? chunk.latency : 0,
                finishReason: chunk.finishReason !== undefined ? chunk.finishReason : null
              };
              const rawUsage = (chunk.raw && (chunk.raw.usage || chunk.raw.usageMetadata)) ? {
                usage: chunk.raw.usage,
                usageMetadata: chunk.raw.usageMetadata
              } : (chunk.usage ? { usage: {
                prompt_tokens: chunk.usage.promptTokens,
                completion_tokens: chunk.usage.completionTokens,
                total_tokens: chunk.usage.totalTokens
              }} : null);
              if (rawUsage) normalized.raw = rawUsage;
              write(normalized);
            }
            controller.enqueue(encoder.encode("data: [DONE]\n\n"));
          } catch (e) {
            const envError = e?.error;
            const payload = envError && typeof envError === "object"
              ? { error: envError }
              : { error: { message: e?.message || "Stream error", code: e?.status || 500, type: e?.name || "StreamError" } };
            write(payload);
          } finally {
            clearInterval(interval);
            controller.close();
          }
        }
      });
      return new Response(stream, { headers: { "content-type": "text/event-stream", "cache-control": "no-cache, no-transform", "connection": "keep-alive", "X-Request-ID": requestId, ...cors(request) } });
    }

    return json(404, { error: "Not Found" });
  }
};


