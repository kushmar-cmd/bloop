// Bloop: long text requests to Claude through Netlify AI Gateway, as an Edge Function.
// Why an Edge Function: serverless functions are cut off after 60 seconds, which a long
// lesson can exceed. Edge Functions have no total-time limit once the answer starts
// streaming (they must start within 40 s and use little CPU), so this function only checks
// the request and passes Claude's stream through untouched.
// Photos still go to /api/claude (the serverless function); it is also the fallback.
// Env (scope: Functions): ACCESS_CODE — one or more codes separated by commas.
// The Gateway provides ANTHROPIC_API_KEY + ANTHROPIC_BASE_URL. Optional: BLOOP_MODEL.
import Anthropic from "@anthropic-ai/sdk";

const MODELS = ["claude-sonnet-5-5", "claude-sonnet-5", "claude-sonnet-4-6"];
const MAX_BODY = 200_000;   // text only
const MAX_PROMPT = 60_000;  // characters
const MAX_TOKENS = 16_000;

const env = (k) => { try { return Netlify.env.get(k) || undefined; } catch { return undefined; } };
const json = (status, obj) => new Response(JSON.stringify(obj), {
  status, headers: { "content-type": "application/json", "cache-control": "no-store" },
});

export default async (req) => {
  const codes = String(env("ACCESS_CODE") || "").split(",").map((c) => c.trim()).filter(Boolean);
  const apiKey = env("ANTHROPIC_API_KEY"), baseURL = env("ANTHROPIC_BASE_URL");
  const gatewayOn = !!(apiKey || baseURL);

  // Health check (costs nothing): the app calls it once to choose this route or /api/claude.
  if (req.method === "GET") {
    return json(200, { ok: codes.length > 0 && gatewayOn, access_code_set: codes.length > 0, gateway_active: gatewayOn, edge: true });
  }
  if (req.method !== "POST") return json(405, { error: "method_not_allowed" });
  if (!codes.length) return json(500, { error: "access_code_not_set" }); // fail closed
  const given = (req.headers.get("x-app-code") || "").trim();
  if (!given || !codes.includes(given)) return json(401, { error: "bad_code" });
  if (!gatewayOn) return json(503, { error: "gateway_inactive" });

  const raw = await req.text();
  if (raw.length > MAX_BODY) return json(413, { error: "too_large" });
  let body;
  try { body = JSON.parse(raw); } catch { return json(400, { error: "bad_json" }); }
  const prompt = typeof body.prompt === "string" ? body.prompt.slice(0, MAX_PROMPT) : "";
  if (!prompt.trim()) return json(400, { error: "empty_prompt" });
  if (Array.isArray(body.images) && body.images.length) return json(400, { error: "images_not_supported_here" });

  const preferred = env("BLOOP_MODEL");
  const models = preferred ? [preferred, ...MODELS.filter((m) => m !== preferred)] : MODELS;
  const client = new Anthropic({ apiKey: apiKey || "gateway", baseURL: baseURL || undefined, maxRetries: 1 });

  let res, lastErr;
  for (const model of models) {
    try {
      // asResponse(): the raw streaming response, not parsed here (keeps CPU use tiny).
      res = await client.messages.create({
        model, max_tokens: MAX_TOKENS, stream: true,
        messages: [{ role: "user", content: prompt }],
      }).asResponse();
      break;
    } catch (e) {
      lastErr = e;
      const s = e?.status;
      if (s === 404 || (s === 400 && /model/i.test(String(e?.message || "")))) continue; // model not offered: try the next
      break;
    }
  }
  if (!res) {
    const s = lastErr?.status;
    console.error("bloop edge upstream error", s, String(lastErr?.message || lastErr).slice(0, 300));
    const out = s === 429 || s === 529 ? 429 : s === 413 ? 413 : s === 401 || s === 403 ? 503 : 502;
    return json(out, { error: out === 503 ? "gateway_inactive" : "upstream_" + (s || "error") });
  }
  return new Response(res.body, { headers: { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-store" } });
};

export const config = { path: "/api/ai", method: ["GET", "POST"] };
