export default {
  fetch(request, env) {
    const origin = new URL(request.url);
    origin.protocol = "http:";
    return env.ORUNARA_WEB.fetch(new Request(new Request(origin, request), { redirect: "manual" }));
  },
};
