# Changelog

All notable changes to the Ankusa console are documented here. It is the
`jamescarr/ankusa-console` Docker image, tagged `ankusa_console-vX.Y.Z`
([`docs/releasing.md`](../../docs/releasing.md)).

## [Unreleased]

### Fixed

- A link, button or checkbox inside a list row that opens (a click, or Enter
  or Space on it) does only its own thing; it no longer opens the row too.
- In Safari, the first click on Apply after Review in the limit editor is no
  longer lost: a page or panel whose content got shorter keeps a scroll
  offset that content has, so the button no longer jumps under the pointer.

### Removed

- The "This page is not built yet" placeholder page: every destination of the
  rail is a built page.

### Added

- The package: a Phoenix LiveView app on port 4005 that answers `GET /health`
  with its status and version, and its image.
- Configuration from `ANKUSA_CONSOLE_*` environment variables, checked at boot:
  a bad one prints `config error: <message>` and exits 78; an https
  `ANKUSA_CONSOLE_URL` redirects plain requests to https and sets HSTS.
- The fleet it is built and tested against: `docker-compose.yml` with two
  Ankusa nodes and the NATS, Kafka and Redis brokers their lifecycle events go
  to, `dev/seed.exs`, and the test helpers (`AnkusaConsole.FleetCase`, a stub
  node, the brokers' stream and topic).
- The drill, `dev/drill.exs`: self-asserting cases (`dev/drill/case_*.exs`) run
  against the test fleet, every one or those `CASE` names, each printing
  `PASS <name>: k=v …` or `FAIL <name>: <why>`; it exits 1 when one failed.
- `DESIGN.md`: what the console looks like and how it behaves: layout, type,
  the light and dark themes, status words, keys and states. Every UI change is
  built to it.
- The client of the nodes' operator API (`AnkusaConsole.Api`): one request
  function with deadlines and no hidden retry, one error shape with the node's
  own code and message, and a function per operation; a credential's token
  never shows in `inspect/1`.
- The fleet's nodes (`AnkusaConsole.Fleet`): a name in `ANKUSA_CONSOLE_NODES`
  that resolves to several addresses is one node per address, looked up again
  every 30 s; a failed lookup changes nothing; at most 50 nodes.
- The client of the nodes' route-management API (`AnkusaConsole.Api.Routes`):
  routes, a tenant's routes, the IP rules and the dry run; and a contract test
  that holds every operation the console calls against core's OpenAPI
  document, so a route renamed or moved in core fails the console's checks.
- A poller per node (`AnkusaConsole.Fleet.Poller`): each node's health and
  readiness every 5 s as a status (healthy, degraded, not ready, draining,
  unauthorized, unreachable after three missed probes, connecting), read with
  `AnkusaConsole.Fleet.snapshot/1` and `statuses/0`; a change is announced on
  `"fleet"` at most once a second per node, and `AnkusaConsole.Changed` sends a
  `{:changed, kind, key}` hint at most once per 500 ms.
- Sign-in with an Ankusa admin token at `/sign-in`: the fleet checks it holds
  `tenant:*` and every read scope the console's shared polling shows, the
  token stays on the server and the cookie holds only a session id, sessions
  end after `ANKUSA_CONSOLE_SESSION_TTL_S` unused, ten attempts a minute per
  address; every page redirects to `/sign-in` without a session, and
  `ANKUSA_CONSOLE_AUTH=none` signs nobody in.
- What each node is (`AnkusaConsole.Fleet.Facts`, in its snapshot): its roles
  and version, whether limits, suspensions, quota counts, routes and sources
  are per node, in memory or shared through a store, how hooks are routed,
  its config-file sources and where it publishes lifecycle events, read from
  `/v1/config` every 60 s and at once when its config changed; and its queue
  from `/v1/wal` every 5 s. A node given without a routes port takes the one
  its config says.
- Each node's numbers in its snapshot, from `/metrics` every 15 s (60 s after
  a scrape that took over 2 s): its gauges (queue, dead letters, the pen,
  tenants, disk, memory, the lifecycle outbox), five rates per second (hooks
  committed and refused, deliveries that succeeded and failed, dead letters),
  six series of the last 120 samples, and the 20 busiest tenants by pending,
  in-flight and ingest; a scrape over 32 MiB is not read.
- Who a write goes to (`AnkusaConsole.Fleet.targets/1`): the nodes that hold
  limits, suspensions, quota counts, routes, sources, replays and the pen,
  grouped by the store they share, a node with unknown facts as a group of its
  own; every node read at once with an unreachable one not asked
  (`read_each/3`); several nodes' pages of one list merged in key order
  (`merge_pages/3`); and whether the nodes agree
  (`AnkusaConsole.Fleet.Convergence`: in sync, drifted, unknown, shared).
- The lifecycle event intake (`AnkusaConsole.Events`): a lifecycle event a
  node published to NATS, Kafka or Redis becomes a row of the event ring (the
  newest 500, with every source it came through), one `"changed"` hint, an
  alert unless it was replayed or is over 10 minutes old, and an immediate
  read of the publishing node's audit trail; hooks on the same channel are
  ignored without being decoded, and a source that cannot reach its broker
  reports why and tries again every 5 s without stopping the console.
- Every node's audit trail, followed every 2 s (`AnkusaConsole.Activity`): a
  change made on any node, by anyone, is a row of the fleet's activity (the
  newest 2 000), a `{:changed, kind, key}` hint, and for a tenant suspended,
  resumed, near or over its quota or with a full hold share, one alert
  (`AnkusaConsole.Alerts`); a node whose trail was replaced or restored is
  read again from its newest rows.
- A write spread over the fleet (`AnkusaConsole.Fleet.Write.run/4`): once per
  node or shared store, all at once, under the operator's token and one
  request id every node's audit trail records, with what each node answered;
  a write moves to another node of a shared store only when the first
  provably did not take it, a `409 policy_conflict` is repeated once, and a
  write that may have reached a node is never sent again behind the
  operator's back.
- The shell every page lives in: a rail with the eight destinations (Overview,
  Tenants, Routes, Sources, Dead letters, Replays, Quarantine, Activity), the
  current one marked, collapsible to icons; at its foot the fleet's status dot
  ("n of m nodes", live), the theme toggle and the operator with Sign out; the
  newest five alerts as they happen; the light and dark themes of `DESIGN.md`,
  following the system unless the operator chose one. Every page's address
  exists (`/`, `/nodes/:id`, `/tenants`, `/tenants/:tenant`, `/routes`,
  `/sources`, `/dlq`, `/replays`, `/quarantine`, `/activity`), most of them
  as a placeholder until their page is built.
- The components every page is built from (`AnkusaConsoleWeb.UI`): statuses
  in DESIGN.md's words, the page header, dense tables, filters, the detail
  panel that slides over a list and closes on Esc, JSON with a copy button, a
  diff of two values, sparklines and stats with their numbers, a value per
  node, a write's result per node with Retry on the ones that failed, the
  partial, changed, empty, error and loading states, the confirmation dialog
  of a destructive action, keys, and ages that tick in the browser; a page
  reads the fleet again at most once a second when it changed
  (`AnkusaConsoleWeb.Refresh`); and, in development, every one of them in
  every state at `/dev/gallery`.
- The Tenants page (`/tenants`): open any tenant by its id, and the lists the
  nodes can give, since no endpoint lists a fleet's tenants: the tenants with a
  limit of their own, page by page, each marked In sync or Drifted across the
  nodes; the busiest tenants by the nodes' metrics; and, on request, the
  tenants suspended recently according to the nodes' audit trails, each
  confirmed with its node, beside each node's own count of suspended tenants.
- Keys and the command palette: `Cmd/Ctrl+K` (or "Go to…" in every page's
  header) opens a palette of every destination, a tenant or route by its id,
  each node, the theme, the rail, the list of keys and Sign out, filtered as
  you type; `g` then a letter goes to each destination, `/` focuses the page's
  filter, `j`, `k` and the arrows move through a list, `?` lists every key.
  The single-letter keys do nothing while a field has focus and can be turned
  off from the list of keys.
- The overview at `/`: the fleet on one screen. A strip of numbers (nodes by
  status, ingest and delivery per second, pending, dead letters, held hooks,
  suspended tenants, open breakers), a tile per node with its status, failing
  checks and their reasons, ingest, queue and the age of its last answer,
  live, an unreachable node dimmed with its last numbers; how the fleet
  shares limits, quota counts, routes, sources and lifecycle events; and the
  eight newest changes.
- A node's page (`/nodes/:id`): its readiness checks with each reason in
  words; its queue, dead-letter and quarantine numbers, its six series and its
  busiest tenants; and its config as the node redacts it, read with the
  operator's token, as a tree that folds with a filter over keys and values.
  It follows the node live, and an unreachable node keeps its last answer,
  dimmed, with its age.
- A tenant's page at `/tenants/<id>`: where it stands on every edge node (the
  limit in force and where it comes from, the quota's count and window, the
  queue, the held hooks beside its share, the suspension), the held hooks and
  quota counts added up for the fleet, whether the nodes agree on its limit
  and its suspension, and its recent changes from each node's audit trail; a
  change made on any node shows within seconds, without a reload.
- The limit editor on a tenant's Limit tab: its rate, body bytes, queue caps,
  quota and hold, checked before anything is sent, reviewed key by key with
  where it will be written, then written to every edge node (once through a
  shared store) with each node's answer kept on the page and a node's refusal
  in its own words; Remove override hands every node back its configured
  limit, and a drifted limit is repaired by applying one node's to all.
- The Suspension tab of a tenant's page: the suspension on each node (mode,
  reason, since) and whether they agree; Suspend, in reject or quarantine
  mode with an optional reason, asks first and names the nodes it writes to
  (those without a disk queue are marked, since they refuse quarantine);
  Resume lifts it everywhere and links to the hooks held meanwhile; Reset
  quota clears each edge node's count and says what it was, or that no quota
  applies there. Each node's answer stays on the page, with Retry on the ones
  that failed.
- The Routes page (`/routes`): the fleet's routes in id order, a page of each
  node's table at a time, each saying whether the nodes agree, with a route
  one node lacks shown as Drifted; a filter for the enabled or disabled routes
  of a page; a route opened by id or from its row in a panel with its
  definition, the nodes that lack it, how the nodes differ, and each node's
  revision and last change; and a note when nodes keep routes in memory (they
  forget the ones made through the API on a restart) or have route management
  off. A tenant's Routes tab lists the routes that tenant owns.
- Writing routes from the Routes page: New route (prefilled from a tenant or
  source) and Edit open a form of the route's tenant, source, path, methods,
  its own IP rules and metadata, checked before anything is sent and reviewed
  key by key with where it will be written and, on nodes that keep routes in
  memory, that they forget it on a restart; then it is written to every node
  that holds routes (once through a shared store). A node's refusal is shown
  beside the field it names, and a route that already captures the path is
  named as a link. Each row and the panel have an enabled switch, Delete asks
  first, and a drifted route is repaired by applying one node's definition to
  all. Each node's answer stays in the route's panel, with Retry on the ones
  that failed.
- The IP rules tab of the Routes page: the global rules on every node and
  whether they agree; the default and the ordered rules edited in place (add,
  move, remove), checked before anything is sent, reviewed key by key with
  where they will be written, then written to every node with each node's
  answer kept on the page; on drifted rules, one node's list to start from.
  The Test a request tab: what each node would do with a method, a path and a
  client address, why, the route that matched and the IP rule that decided,
  with a mark when the nodes would not treat it alike; the request is kept in
  the address.
- The Dead letters page (`/dlq`): a tab per dispatch node with its count, and
  that node's dead letters, newest first, with when, the tenant, the source,
  the sink's number, the error class, the reason, the size and the id;
  filtered by tenant, source, sink, error class and time, the filters kept in
  the address; Next pages with the node's own cursor, and a short page says
  that the node examines a bounded part of its dead letters per request. A row
  opens the dead letter in a panel (bodies are never returned). "Replay these"
  carries the filters to Replays, and a change on the node shows "This list
  changed" instead of moving the list.
- The Sources page: a tenant's sources made through the API, in name order,
  each with its source id, where a hook for it is posted as the fleet routes,
  its verifier and sinks, and whether the nodes agree (In sync, Drifted, the
  nodes that lack it); a source opens in a panel with the entry as the nodes
  redact it, how the nodes' copies differ, and, where routes are enabled, the
  links that test its path and make the route a hook needs. Below, the
  sources the nodes' config files define, which the sources API never lists,
  with the nodes that define each. A tenant's Sources tab lists its sources.
- The image's commands: `start`, `check-config` (prints `config ok: …` or the
  `config error:` line and exits 78), `version`, `healthcheck`, and `remote`
  and `rpc` to reach the running console over Erlang distribution, which
  listens on loopback only. `docker.yml` builds and smoke-tests the image on
  every change to the console or `sdk-elixir`, publishes
  `jamescarr/ankusa-console:edge` from `main`, and releases it on an
  `ankusa_console-vX.Y.Z` tag.
- The Replays page (`/replays`): every replay job of the fleet, newest first,
  with its kind, its filter in words, each node's state, and what it moved,
  delivered and dead-lettered again, kept current as each node's jobs are
  read (every 5 s while one runs, else every 30 s). A job opens in a panel
  with each node's copy (its state and why it paused itself or failed, and
  its counters); Pause, Resume, Cancel (asked first) and its rate go to every
  node that has it, each node's answer kept on the page. New replay, from the
  page or from "Replay these" on Dead letters, starts a dead-letter replay or
  a quarantine release on every node that can run it under one job id, after
  a review naming those nodes, and opens it.
- Lifecycle events from NATS (`ANKUSA_CONSOLE_EVENTS=nats`): a plain
  subscription on `ANKUSA_CONSOLE_NATS_SUBJECT` that takes every event from
  the moment it is made and never answers a message (the node's JetStream
  acknowledgement is the stream's to send). It subscribes again by itself when
  the connection comes back, and reports why it is disconnected meanwhile.
  The development console reads node `a`'s events from the fleet's NATS.
- Writing sources from the Sources page: New source (a name and its JSON
  spec, parsed as it is typed) and Edit (the entry as the nodes show it),
  reviewed key by key with where they will be written, then written to every
  node that keeps the fleet's sources, each node's answer kept in the
  source's panel with Retry on the ones that failed. A value a node hides
  (`[REDACTED]`) must be replaced before a review; `verify.secret` may be left
  out instead and each node keeps its own. A save creates the source on a
  node that lacks it. A node's refusal is shown in its own words, and a name
  that exists links to that source. A created source on a fleet with routes
  enabled offers the route a hook needs. Delete asks first; a node whose
  queue still holds deliveries of the source says how many, and they can be
  dead-lettered so the source is deleted.
- The Quarantine page (`/quarantine`): the hooks each edge node holds, a tab
  per class (verification: hooks that failed verification; policy: hooks
  held for a tenant past its quota or while suspended) and a tab per edge
  node with its pen's numbers. A list is the newest 100, 500 or 1,000 of a
  class on that node, filtered by tenant, source and, on the policy class,
  reason; it says when a filter applies to the rows read rather than on the
  node. A hook opens in a panel. Purge, after a confirmation that repeats
  the filter, deletes up to 1,000 matching hooks on every edge node and says
  what each deleted, with Purge again where more may remain; a hook can be
  purged by itself from its panel. Release starts one quarantine replay job
  on every node that can release its pen, after a review naming them, and
  opens it; an edge node without the dispatch role is named as unable to.
- Lifecycle events from Kafka (`ANKUSA_CONSOLE_EVENTS=kafka`): every
  partition of `ANKUSA_CONSOLE_KAFKA_TOPIC`, from the moment the console
  subscribes, with no consumer group and no committed offset, so every
  console gets every event. A topic that is not there is reported as such and
  never created; a partition added to the topic is read within a minute. It
  connects again by itself when the brokers come back, and reports why it is
  disconnected meanwhile. The development console also reads node `a`'s
  events from the fleet's Kafka.
- Lifecycle events from Redis pub/sub (`ANKUSA_CONSOLE_EVENTS=redis`): a
  subscription to `ANKUSA_CONSOLE_REDIS_CHANNEL` that takes every event
  published from the moment it is made (Redis keeps none). It subscribes again
  by itself when the connection comes back, notices a connection that went
  silent, and reports why it is disconnected meanwhile; the URL's password is
  kept out of every process state and report. The development console reads
  node `b`'s events from the fleet's Redis.
- `examples/console`: the console image in front of two nodes that share their
  limits through Redis and publish lifecycle events to NATS JetStream;
  `docker compose up --build -d --wait && ./run.sh` checks sign-in, both nodes
  on the overview, a limit written through one node in force on the other, and
  how the overview says the fleet shares state.
- The Activity page (`/activity`): every change on every node, newest first,
  live, with a console write that reached several nodes shown as one row with
  a chip per node; Pause, a count of the new rows while the list is held, and
  Load older, which reads further back from each node without skipping a row;
  and an Events tab with the lifecycle events as they arrive, each source's
  state, where each node publishes, and a warning for a node that publishes to
  a Redis channel nothing here subscribes to.
- `docs/console.md`, the console's page on the documentation site: what it is
  and is not, running the image with every environment variable, the tokens
  and scopes it needs, how a write reaches every node, routes on the default
  store, how changes arrive and what each event broker costs, what it cannot
  know, and every page with a screenshot. The drill's `docs_env` case fails
  when the page's variable table and `AnkusaConsole.Config` differ.
