# AI and MCP activity

To investigate a failing tool, select it in **MCP tools**. Its failed calls show the client, duration and trace or session for each failure. Open the trace to see what happened around that call. **Show all calls** includes successful calls from other clients. Select **MCP clients** to follow the same workflow from a client.

Open `/ai-activity` with the deployment's reviewer credentials. The page reads captured events from the project's DuckDB warehouse through the same native or Worker query service used for product analytics.

Select 24 hours, 7 days, 30 days or 90 days. MCP tools and clients are ranked by call count. AI models are ranked by generation count. Each view shows the 50 busiest groups. Failure counts use the reported MCP or AI error flag. For AI events without a flag, an HTTP error status or supplied error also marks a failure. The p95 uses the measured durations in the group. MCP durations are milliseconds and AI latency is reported in seconds. Missing durations are excluded.

Input and output tokens sum the reported generation fields. Reported cost sums generation-level USD amounts. A supplied total takes precedence over individual input, output, request and web-search cost components. A dash means no generation reported the corresponding field. A partially priced group shows the number of priced generations. Trace and span amounts are excluded from generation totals.

Recent activity groups events by `$ai_trace_id`, including MCP tool calls that carry the same ID. Standalone MCP calls group by `$session_id`. Other ungrouped events can be opened individually using their event UUID. Open a group to see its full chronological timeline, including span and parent IDs and related exception occurrences. Replay links require a matching recording session in the project. The person link opens the distinct ID's journey. The trace response contains event metadata and does not expose prompts, outputs or tool arguments.

The read API is `GET /ai-activity/api/activity`. Use `days=1|7|30|90` for the overview, or pass `group_type=trace|session|event` and `group_id` for a timeline. Recent groups and timeline pages return a `next_offset` for the next 50 rows. The reviewer binds the deployment's project and team.

Properties follow the [PostHog AI event reference](https://posthog.com/docs/ai-observability/installation/manual-capture) and [PostHog MCP event reference](https://posthog.com/docs/mcp-analytics/installation/other-languages). Hogflare accepts the named MCP tool-call event from custom instrumentation as well as PostHog's MCP SDK.
