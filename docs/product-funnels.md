# Product funnels

In Analytics, choose **Funnel**, then enter two to ten event names in the order people should complete them. Each step can match an exact event property value. Property names are literal top-level keys. An empty value matches an empty string, and a missing property matches no value. Choose a conversion window of 1 to 2,160 hours and a daily, weekly, or monthly trend. An optional breakdown groups people by the selected property on their entry event.

Save a funnel to reopen it with its settings, add it to a dashboard, or issue a token through **API access**. See [Saved insights](saved-insights.md) for links, dashboard date ranges, and token management.

## How people are counted

Each linked person enters once at the first matching step-one event in the selected date range. When a person has no profile, their distinct ID identifies them. Anonymous and identified events can complete the same journey across different sessions when the warehouse links their IDs. The date range includes its lower bound and excludes its upper bound. Later steps can occur beyond the selected date range, up to and including the entrant's conversion deadline. Each step uses the next matching event in order. When timestamps tie, event UUIDs establish a stable order. Retried UUIDs count once. Separate older events without UUIDs can count as separate steps.

An entrant is mature once their whole conversion window has elapsed. Mature entrants supply the denominator for conversion and the step totals. The **In progress** count includes all other entrants until their deadlines, including people who have already reached the final step. A result with zero mature entrants has an undefined conversion rate. The trend assigns a person to the UTC date of entry, uses Monday for weekly buckets, and preserves empty intervals. Breakdown rows include separately labeled missing and empty values. The largest 25 groups are shown when the entry property has more groups. Overall totals still cover every group and the entire matching population.

Click a reached count to inspect the event that reached that step. A drop before a step means the person reached the preceding step and missed the selected step by their deadline. In that case, the preceding event supplies the evidence. The contributor list has pages of 50 and can be scoped by a breakdown group or trend bucket. A replay link is available when the evidence session has a recording in the same project and team. The link opens at the evidence event's timestamp. People can also be opened by their contributing actor ID.

## Reuse a funnel cohort

Open a reached or dropped count, enter a cohort name, and choose **Save cohort**. The cohort stores the funnel steps, selection, property filters, conversion window, entry dates, observation time, and any selected breakdown or entry bucket. Hogflare evaluates those rules against the current warehouse on each use. Late-arriving events, linked identities, or erased data can change membership. The cohort covers every matching person across contributor pages.

**Use in retention** opens the retention editor with that population selected. Saved retention insights, dashboard tiles, and callable results keep the cohort selection. **View recordings** lists the members’ recorded sessions, including sessions outside the funnel entry dates. Opening a recording with drop-off evidence seeks to the preceding matched step. Other recordings open at the beginning. To reopen a cohort, choose **Saved cohort** in retention or **Cohort recordings** in Replay.

## Callable results

The callable response identifies the analysis as `kind: funnel` and carries its metrics in `result`. The result contains `entered`, `converted`, `conversion_rate`, `pending`, step counts, a chronological `series`, and any entry-property `breakdowns`. `conversion_rate` is a fraction from zero to one, or null when there are no mature entrants. `steps[].dropped` counts people who reached the preceding step and missed the named step. The first step has no preceding drop-off. `as_of` gives the UTC observation time used for the conversion deadlines. `latest_matching_at` is the latest matched event used by any mature contributor and is null when no mature person entered.
