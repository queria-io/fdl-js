import { check } from "./check.mjs";

export default {
  async fetch(request) {
    if (new URL(request.url).pathname !== "/") return new Response(null, { status: 404 });
    const colo = request.cf?.colo ?? null;
    try {
      const result = await check();
      return Response.json({ ok: true, colo, result });
    } catch (error) {
      return Response.json({ ok: false, colo, error: String(error) }, { status: 500 });
    }
  },
};
