import {rows} from "../../scripts/replay_demo_stub.mjs";
import {serveReplayWarehouse} from "../../scripts/replay_demo_warehouse.mjs";

const events = [...rows];
const start = Date.now() - 10 * 60_000;
for (let i = 0; i < 105; i++) {
  const timestamp = new Date(start - i * 1000).toISOString();
  events.push({
    uuid: `page-${i}`,
    event: "Paging entrant",
    distinct_id: `paged-user-${i}`,
    created_at: timestamp,
    timestamp,
    api_key: "phc_demo",
    properties: {$session_id: `paged-session-${i}`},
  });
}
const server = serveReplayWarehouse(events, 0);
console.log(`replay browser test fixture on ${server.port}`);
