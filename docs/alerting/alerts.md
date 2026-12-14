# Alerts

An alert is a BQL query that Bifract runs on a schedule, sending matches to one or more actions (webhook, email, fractal, lookup). Use alerts to turn a search into a detection.

![Alerts list](../images/alerting/alert-list.png)

## Create an alert

1. Open a fractal or prism and select **Alerts** in the sidebar. The **Rules** tab opens.
2. Click **Create alert**.
3. Type a name in **Name this alert**. `{{field}}` placeholders are filled from the first matching row.
4. Enter the BQL query and click **Run** to preview what it would have matched.
5. In the right-hand panel, pick a **Type** and **Severity**, and add **Labels**, **Actions**, **References** and a **Description** as needed.
6. Click **Create alert**.

![Alert editor](../images/alerting/alert-editor.png)

To change an alert, click its row in the list, then **Edit**. The editor's **Tests** tab holds sample events the rule should or should not match; for testing rules from a repository or CI, see [Testing Rules](testing-rules.md).

To bring in existing rules, use **Import and export > Import YAML or Sigma**, or sync them from Git with [Alert Feeds](alert-feeds.md). An alert name is unique within its fractal or prism, so the same rule can be added to several. Importing a rule whose name is already taken here updates that alert.

## Alert types

| Type | How it runs |
|------|-------------|
| **Event** | Matches new logs as they arrive. Cannot use aggregations (`groupBy()`, `count()` and so on). |
| **Compound** | Aggregates over a fixed **Window** (default 15 minutes), for thresholds such as "5 failed logins from one IP". |
| **Scheduled** | Runs on a **Schedule** (hourly, daily, weekly, monthly or a cron expression) over a **Query window** looking back from now. |

The editor sets the type from the query: an aggregation switches it to Compound.

## Editor fields

| Field | Description |
|-------|-------------|
| Severity | Critical, High, Medium, Low or Informational. Carried into action payloads. |
| Labels | Tags for filtering, e.g. `attack.t1059.001`. ATT&CK tags feed [ATT&CK Coverage](attack-coverage.md). |
| Throttle | **Suppress repeats for** a number of seconds, optionally **Per** field value (see [Throttling](#throttling)). |
| Late logs | **Ignore matches delayed by** more than this many seconds; 0 turns it off (see [Late logs](#late-logs)). |
| Actions | Actions to run on a hit. Actions are defined once and shared across alerts. |
| References | Links for context, e.g. MITRE ATT&CK pages. |
| Description | What the alert detects and what to do. Included in webhook payloads. |

Severity, Throttle and Late logs start from the scope's [defaults for new alerts](#defaults-for-new-alerts).

## Create an action

1. In **Alerts**, open the **Actions** tab.
2. Click **Create action** and pick a type.
3. Fill in the form and click **Save**.
4. Attach it to an alert from the editor's **Actions** list.

![Webhook action form](../images/alerting/action-webhook.png)

| Action | What it does |
|--------|--------------|
| **Webhook** | Sends the alert to an HTTP endpoint (POST, PUT or PATCH) with optional auth, custom headers and a custom body template. **Preview payload** and **Send test** check it before saving. See [Webhooks](../api/webhooks.md). |
| **Email** | Emails recipients. Configure the mail server first under **Email settings**. |
| **Fractal** | Writes matching logs into a target fractal, so detections are searchable and can feed other alerts. |
| **Lookup** | Upserts matched values into a [lookup](../features/dictionaries.md), e.g. to build a watchlist of suspicious IPs. |

## Change actions on many alerts

1. In the **Rules** tab, tick the alerts to change. Shift-click selects a run of rows, and the header box selects the page. Once a page is selected, **Select all N matching alerts** extends the selection to everything the current filters show.
2. Click **Actions** in the bar above the table. Each action shows how many of the selected alerts already run it: all, none, or a count such as `12 of 52`.
3. Click an action to add it to every selected alert, and click again to remove it from every selected alert. An action on only some of them returns to unchanged on a third click.
4. Click **Review**. The summary lists what will change, for example *Add Slack #soc to 40 alerts (12 already have it)*. Click **Apply**.

The toast that follows has an **Undo** button. Undo reverses only what the edit changed: alerts that already ran an added action keep it.

- Adding an action an alert already runs, or removing one it does not run, leaves that alert untouched, and other actions on the alert are never affected.
- Every changed alert records a revision, so each one can be diffed or restored from its history.
- An edit that would make an alert newly fail a blocking rule under **Policies**, such as removing its last action when a rule requires one, is refused. The review names those alerts, and **Leave these out** retries without them.
- When the fractal reviews alert changes, **Propose change** opens a single proposal covering every alert. It merges like any other proposal.
- Feed alerts cannot be changed this way.

To work from the action's side instead, open the **Actions** tab and click an action's **Used by** count (or **Choose alerts** in its menu). Check or uncheck alerts, then click **Review**.

Over the API, `POST /api/v1/alerts/batch-actions/preview` reports what an edit would do and `POST /api/v1/alerts/batch-actions` applies it. Both take a list of changes, each naming alerts and the actions to add and remove:

```json
{
  "changes": [
    {
      "alert_ids": ["<alert id>", "<alert id>"],
      "add": [{ "kind": "webhook", "id": "<webhook id>" }],
      "remove": [{ "kind": "email", "id": "<email action id>" }]
    }
  ]
}
```

`kind` is `webhook`, `email`, `fractal` or `dictionary`. A response that applied the edit includes `undo`, a list of changes that reverses it.

## How evaluation works

The alert engine evaluates every enabled alert on each tick (default every 60 seconds). Event alerts track a cursor on ingest time, so no logs are missed across restarts. One evaluation reads at most 10,000 rows.

`comment()` and `pgr()` only work in a search, so an alert using either is refused when saved. A saved alert that already uses one must drop it before it can be edited.

Re-enabling a disabled alert restarts its cursor 5 minutes before now. Logs that arrived while it was disabled are not evaluated.

Execution history, including matched and suppressed counts, is under **System > Alert engine**.

## Throttling

A throttle suppresses repeat firings for a window. Without a **Per** field, the whole alert shares one window. With **Per** set to `host`, each host gets its own window: a new host fires while a host already seen stays suppressed.

Suppressed rows reach no action, including the system `alerts` fractal. Windows are stored in PostgreSQL, so a restart does not reset them.

## Late logs

Alerts evaluate on arrival time, so a source that reconnects and flushes a week-old backlog would fire on all of it. **Ignore matches delayed by** drops a match whose event time trails its arrival by more than the set number of seconds.

- The check is one-sided: an event dated in the future (a fast clock) is never dropped.
- It runs inside the ClickHouse query, so a compound alert counts only timely events and `join()` applies it to both sides.
- Dropped rows are not recorded anywhere.
- Restored archive data is never evaluated by alerts, so you do not need this setting for restores.
- The editor's **Tests** tab ignores it, since test events are old by nature.

## Defaults for new alerts

Fractal and prism admins set what a new alert starts with under **Alerts > Policies > Defaults for new alerts**. A prism keeps its own defaults and does not inherit its fractals'. A blank control is unset and the built-in value applies.

| Default | Built-in value |
|---------|----------------|
| Severity | Medium |
| Suppress repeats for | Off |
| Throttle per field | None (the whole alert shares one window) |
| Ignore late logs | Off |

- The editor prefills a new alert with them, and the author can change any value before saving.
- A new alert created another way takes a default for each setting it leaves out: the API, YAML and Sigma import, bundles, the MCP server and [models](../features/models.md). A value it sends, `0` included, is kept. Throttle counts as one setting, so sending either the window or the field skips both defaults.
- A Sigma rule without a `level` takes the default severity. An alert YAML file without `maxEventLagSeconds` takes the default late-logs value.
- A proposal of a new alert records the defaults when it is submitted, so reviewers approve the values that will be written.
- Existing alerts, feed alerts and an import that replaces an alert of the same name are never changed.

Over the API, `GET /api/v1/alert-defaults` reads them and `PUT /api/v1/alert-defaults` replaces them, for example `{"max_event_lag_seconds": 600, "severity": "low"}`.

## Fields sent to actions

A filter-only query (no pipeline commands and no `:=` assignments) reads just `timestamp`, `log_id`, the fields in its conditions, the **Per** throttle field and any `{{field}}` in the name. This keeps evaluation cheap, but means webhook, email and lookup actions receive only those fields.

Fractal actions are not affected: they re-fetch the full log for up to 1,000 rows per trigger.

To send more fields to a webhook, add an explicit `table()`:

```
image=/powershell/i | table(image, user, commandline, timestamp, log_id)
```

## Settings

Admins set these under **Settings > Platform > Alerts**. They are stored in PostgreSQL and apply without a restart.

| Setting | Default | Description |
|---------|---------|-------------|
| Query timeout | 5s | Maximum runtime of one alert query. An alert that exceeds it is disabled, with the reason shown on the alert. |
| Evaluation interval | 60s | How often the engine runs. Minimum 60s. |
| History depth | 10 | How many revisions each alert keeps for diffing and rollback. |
