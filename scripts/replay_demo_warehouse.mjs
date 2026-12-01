import { Database } from "bun:sqlite";

// The demo and replay integration tests execute the same queries as the
// Worker. SQLite supplies the relational engine; these functions implement
// the small set of Basin SQL JSON and text primitives used by replay.
export function serveReplayWarehouse(rows, port, onQuery) {
  const db = new Database(":memory:");
  db.exec(`create table hogflare_events (
    uuid text, event text, api_key text, distinct_id text, created_at text,
    timestamp text, properties text
  )`);
  db.function("json_get_str", (json, key) => {
    const value = json == null ? null : JSON.parse(json)?.[key];
    return typeof value === "string" ? value : null;
  });
  db.function("json_get_json", (json, key) => {
    const value = json == null ? null : JSON.parse(json)?.[key];
    return value == null ? null : JSON.stringify(value);
  });
  db.function("contains", (value, needle) =>
    value == null || needle == null ? null : Number(value.includes(needle))
  );
  const insert = db.prepare("insert into hogflare_events values (?, ?, ?, ?, ?, ?, ?)");
  for (const row of rows) {
    insert.run(row.uuid, row.event, row.api_key, row.distinct_id, new Date(row.created_at).toISOString(),
      row.timestamp ? new Date(row.timestamp).toISOString() : null, JSON.stringify(row.properties));
  }
  db.exec("pragma query_only = on");
  return Bun.serve({
    hostname: "127.0.0.1",
    port,
    async fetch(request) {
      try {
        const { query } = await request.json();
        if (typeof query !== "string" || !query.startsWith("select ")) {
          return Response.json({ error: "Expected a SELECT query." }, { status: 400 });
        }
        onQuery?.(query);
        // SQLite reserves DEFAULT and stores timestamps as UTC text. Keep
        // user string literals intact apart from normalizing timestamp offsets.
        const sql = query.replace(/'(?:''|[^'])*'|\bdefault\.hogflare_events\b/g, (token, index) => {
          if (token === "default.hogflare_events") return "hogflare_events";
          if (/(?:created_at\)?|timestamp) [<>=]+ $/.test(query.slice(0, index))) {
            const time = Date.parse(token.slice(1, -1));
            if (Number.isFinite(time)) return "'" + new Date(time).toISOString() + "'";
          }
          return token;
        });
        return Response.json({ result: { rows: db.query(sql).all() } });
      } catch (error) {
        return Response.json({ error: error.message }, { status: 400 });
      }
    },
  });
}
