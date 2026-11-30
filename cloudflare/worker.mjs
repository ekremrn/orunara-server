export default {
  async fetch(request, env) {
    const origin = new URL(request.url);
    let path;
    try {
      path = decodeURIComponent(origin.pathname).replace(/\/{2,}/g, "/");
    } catch {
      return new Response("Invalid path", {status: 400});
    }
    if (path.startsWith("/api/")) {
      const selection = path === "/api/scenarios/select" && request.method === "POST";
      const limiter = selection ? env.SELECTION_LIMIT : env.API_LIMIT;
      const key = request.headers.get("CF-Connecting-IP") || "unknown";
      const {success} = await limiter.limit({key});
      if (!success) {
        return Response.json({code: "rate_limited", message: "Too many requests."}, {
          status: 429,
          headers: {"Retry-After": "60", "Cache-Control": "no-store"},
        });
      }
    }
    origin.protocol = "http:";
    return env.ORUNARA_WEB.fetch(new Request(new Request(origin, request), {redirect: "manual"}));
  },
};
