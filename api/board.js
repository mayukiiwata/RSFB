// 作戦ボードの書き込みを保管するAPI（Vercel + Upstash Redis）
// GET  /api/board        → 全部の書き込みとメモを返す
// GET  /api/board?v=番号 → 変化がなければ {unchanged:true} だけ返す
// POST /api/board        → {ops:[{k:"i"|"m", id, v:JSON文字列 または null(削除)}]}
const REDIS_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

async function pipe(cmds) {
  const r = await fetch(REDIS_URL + "/pipeline", {
    method: "POST",
    headers: { Authorization: "Bearer " + REDIS_TOKEN, "Content-Type": "application/json" },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error("redis " + r.status);
  return (await r.json()).map((x) => {
    if (x.error) throw new Error(x.error);
    return x.result;
  });
}

function toObj(a) {
  const o = {};
  for (let i = 0; i < (a || []).length; i += 2) o[a[i]] = a[i + 1];
  return o;
}

module.exports = async (req, res) => {
  res.setHeader("Cache-Control", "no-store");
  // タブごとの保存先（光輝: board / 悠久: boardyk）
  const P = req.query && req.query.b === "yk" ? "boardyk" : "board";
  if (!REDIS_URL || !REDIS_TOKEN) return res.status(503).json({ error: "storage not connected" });
  try {
    if (req.method === "GET") {
      const [v] = await pipe([["GET", P + ":v"]]);
      const vn = Number(v || 0);
      const cv = req.query && req.query.v;
      if (cv !== undefined && Number(cv) === vn) return res.status(200).json({ unchanged: true, v: vn });
      const [i, m] = await pipe([["HGETALL", P + ":i"], ["HGETALL", P + ":m"]]);
      return res.status(200).json({ v: vn, i: toObj(i), m: toObj(m) });
    }
    if (req.method === "POST") {
      let body = req.body;
      if (typeof body === "string") body = JSON.parse(body);
      const ops = (body && body.ops) || [];
      if (!Array.isArray(ops) || ops.length > 3000) return res.status(400).json({ error: "bad request" });
      const cmds = [];
      for (const o of ops) {
        if (!o || (o.k !== "i" && o.k !== "m") || typeof o.id !== "string" || o.id.length > 40) continue;
        const key = P + ":" + o.k;
        if (o.v === null || o.v === undefined) cmds.push(["HDEL", key, o.id]);
        else if (typeof o.v === "string" && o.v.length <= 60000) cmds.push(["HSET", key, o.id, o.v]);
      }
      cmds.push(["INCR", P + ":v"]);
      const out = await pipe(cmds);
      return res.status(200).json({ v: out[out.length - 1] });
    }
    return res.status(405).json({ error: "method not allowed" });
  } catch (e) {
    return res.status(500).json({ error: String((e && e.message) || e) });
  }
};
