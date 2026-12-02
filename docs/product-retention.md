# Retention insights

Select **Retention** in Analytics. Choose a start event, a return event, a daily or weekly cohort interval, and the number of periods to observe after the start period. To compare groups, enter a property from the start event, such as `plan` or `$browser`. Save the insight to reopen the definition, use it on a dashboard, or call it with an insight API token.

The date range selects the first observed start of each linked person in the project and team. Earlier events in the warehouse establish whether someone has already started. Late imports and subsequent identity merges can change earlier cohorts. The first start supplies the segment. Up to eight scalar property values appear individually, ranked by entrants across the selected range. Remaining values appear under **Other values**. Absent, null, and non-scalar values appear under **Missing property**. The **All people** view includes everyone who started.

Cohorts start at midnight UTC and weekly cohorts start on Monday. Day 0 or Week 0 is the period in which the person started. A return is the first occurrence of the return event in an exact period after the start timestamp. When you select the same start and return event, a second occurrence is required. A person can qualify once in each return period. The measurement can include returns after the selected start-date range.

Each completed cell shows the retained and eligible counts. The weighted curve divides retained people by the eligible people across all complete cohorts for each period. The denominator therefore can change across periods. Incomplete periods and completed periods with no eligible people appear as dashes. A completed cohort with eligible people and zero returns displays 0%.

Select a nonzero cell to inspect the people who returned, including the entry and first qualifying return for that period. Open either replay link to jump to that event's timestamp when the corresponding session has a recording. The drawer keeps the query's observation time while you page through results.

## API result

The saved definition captures the event pair, interval, horizon, and optional property. The example measures Day 0 through Day 14.

```json
{
  "start_event": "Workspace created",
  "return_event": "Report opened",
  "period": "day",
  "horizon": 14,
  "segment_property": "plan"
}
```

The maximum horizon is 30 periods after the start period. A request can include up to 366 daily or 104 weekly cohorts. The range is start-inclusive and end-exclusive. Retention follows eligible starters up to the query's observation time and the configured horizon.

The retention result includes the effective start range, the observation timestamp, configuration, and groups. Each group contains chronological cohorts with their start counts and per-period cells, plus a weighted curve with retained counts, eligible counts, and fractional rates. A null rate means there are no eligible people for that point. A cell with `mature: false` also has a null return count. The underlying event freshness uses the latest contributing start or first completed-period return among selected cohorts.
