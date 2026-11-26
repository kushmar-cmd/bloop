// Bloop: talks to Claude through Netlify AI Gateway (no Anthropic API key needed).
// The Gateway injects ANTHROPIC_API_KEY + ANTHROPIC_BASE_URL at runtime on credit-based plans.
// Required env var (scope: Functions): ACCESS_CODE — one or more codes separated by commas
// (e.g. "code1,code2"); each user types their own code once in the app.
// Optional env var: BLOOP_MODEL — a model id to try first.
import Anthropic from "@anthropic-ai/sdk";

const MODELS = ["claude-sonnet-5-5", "claude-sonnet-5", "claude-sonnet-4-6"];
const MAX_BODY = 5_500_000;   // Netlify buffered request limit is 6 MB
const MAX_PROMPT = 40_000;    // characters
const MAX_TOKENS = 8000;
const MAX_IMAGES = 3;
const IMG_TYPES = /^image\/(jpeg|png|webp|gif)$/;

const env = (k) => {
  try { const v = globalThis.Netlify?.env?.get(k); if (v) return v; } catch {}
  return process.env[k];
};
const fail = (status, error) =>
  new Response(JSON.stringify({ error }), { status, headers: { "content-type": "application/json", "cache-control": "no-store" } });

export default async (req) => {
  const codes = String(env("ACCESS_CODE") || "").split(",").map((c) => c.trim()).filter(Boolean);
  const codeSet = codes.length > 0;
  const gatewayOn = !!(env("ANTHROPIC_BASE_URL") || env("ANTHROPIC_API_KEY"));

  // Health check: open /api/claude in a browser. Costs nothing.
  if (req.method === "GET") {
    return new Response(JSON.stringify({ ok: codeSet && gatewayOn, access_code_set: codeSet, gateway_active: gatewayOn }), {
      headers: { "content-type": "application/json", "cache-control": "no-store" },
    });
  }
  if (req.method !== "POST") return fail(405, "method_not_allowed");
  if (!codeSet) return fail(500, "access_code_not_set");           // fail closed: never spend credits without a code
  const given = (req.headers.get("x-app-code") || "").trim();
  if (!given || !codes.includes(given)) return fail(401, "bad_code");
  if (!gatewayOn) return fail(503, "gateway_inactive");

  const raw = await req.text();
  if (raw.length > MAX_BODY) return fail(413, "too_large");
  let body;
  try { body = JSON.parse(raw); } catch { return fail(400, "bad_json"); }

  const prompt = typeof body.prompt === "string" ? body.prompt.slice(0, MAX_PROMPT) : "";
  if (!prompt.trim()) return fail(400, "empty_prompt");
  const images = (Array.isArray(body.images) ? body.images : [])
    .filter((i) => i && typeof i.data === "string" && IMG_TYPES.test(i.media_type))
    .slice(0, MAX_IMAGES);

  const content = [
    ...images.map((i) => ({ type: "image", source: { type: "base64", media_type: i.media_type, data: i.data } })),
    { type: "text", text: prompt },
  ];

  const preferred = env("BLOOP_MODEL");
  const models = preferred ? [preferred, ...MODELS.filter((m) => m !== preferred)] : MODELS;
  const client = new Anthropic(); // credentials come from the Gateway

  let stream, lastErr;
  for (const model of models) {
    try {
      stream = await client.messages.create({
        model, max_tokens: MAX_TOKENS, stream: true,
        messages: [{ role: "user", content }],
      });
      break;
    } catch (e) {
      lastErr = e;
      const s = e?.status;
      // Model not offered by the Gateway: try the next one. Anything else: stop.
      if (s === 404 || (s === 400 && /model/i.test(String(e?.message || "")))) continue;
      break;
    }
  }
  if (!stream) {
    const s = lastErr?.status;
    console.error("bloop upstream error", s, String(lastErr?.message || lastErr).slice(0, 300));
    const out = s === 429 || s === 529 ? 429 : s === 413 ? 413 : s === 401 || s === 403 ? 503 : 502;
    return fail(out, out === 503 ? "gateway_inactive" : "upstream_" + (s || "error"));
  }

  // Stream only the text and the stop reason to the app as server-sent events
  // (keeps long lesson builds alive and keeps the app independent of the API's event details).
  const enc = new TextEncoder();
  const emit = (controller, d) => controller.enqueue(enc.encode(`data: ${JSON.stringify(d)}\n\n`));
  const sse = new ReadableStream({
    async start(controller) {
      try {
        for await (const ev of stream) {
          if (ev.type === "content_block_delta" && ev.delta?.type === "text_delta") {
            emit(controller, { type: "content_block_delta", delta: { type: "text_delta", text: ev.delta.text } });
          } else if (ev.type === "message_delta") {
            emit(controller, { type: "message_delta", delta: { stop_reason: ev.delta?.stop_reason ?? null } });
          }
        }
      } catch (e) {
        const busy = e?.status === 529 || e?.status === 429 || /overloaded|rate_limit/i.test(JSON.stringify(e?.error ?? "") + String(e?.message ?? ""));
        const type = busy ? "overloaded_error" : "api_error";
        console.error("bloop stream error", String(e?.message || e).slice(0, 300));
        emit(controller, { type: "error", error: { type } });
      }
      controller.close();
    },
    cancel() { try { stream.controller?.abort(); } catch {} },
  });
  return new Response(sse, { headers: { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-store" } });
};

export const config = { path: "/api/claude", method: ["GET", "POST"] };
