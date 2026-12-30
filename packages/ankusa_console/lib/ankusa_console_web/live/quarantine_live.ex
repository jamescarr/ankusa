defmodule AnkusaConsoleWeb.QuarantineLive do
  @moduledoc """
  `/quarantine`, the quarantine pen: the hooks an edge node holds instead of
  delivering, purged or released from here (`AnkusaConsole.Quarantine`).

  The pen has two classes, a tab each: `verification` (hooks that failed
  verification) and `policy` (verified hooks held for their tenant, past its
  quota or while it is suspended). Each edge node keeps its own pen, so the
  page shows one node at a time: a tab per edge node with its count (from its
  metrics, no request) and its pen's numbers, and the newest entries of the
  class on that node, read with the operator's credential. The route has no
  cursor: a list is the newest 100, 500 or 1 000, and says so when there may
  be older ones. It takes no source filter, nor a tenant filter on the
  verification class, so those apply to the rows read, and the page says so.

  The address holds everything: `?class=`, `?node=`, the filters `tenant`,
  `source_id` and, on the policy class, `reason`; `?limit=` (500 or 1000) and
  `?entry=<id>`, the hook open in the panel.

  Purge deletes, on every edge node, up to 1 000 hooks matching the filter,
  after a confirmation that repeats the filter; its result says what each
  node deleted, and offers to purge again where more remain. "Purge this
  hook", in the panel, deletes one by id on its node. Release starts a
  quarantine replay job on every node that can release its pen, after a
  review naming them, and opens it; an edge node without the dispatch role
  cannot release its own pen, and the page says so.

  The list never moves under the operator: a `{:changed, :quarantine, _}`
  for the node shown, or a change of its count, shows "This list changed"
  with Reload (`AnkusaConsoleWeb.Refresh`, held). For 20 s after a write of
  its own the page reads such a change itself instead, since it is the echo
  of what the operator just did. A node that refuses the operator's token
  ends the session.
  """
  use AnkusaConsoleWeb.Placeholder,
    title: "Quarantine",
    sentence: "The hooks held on each node, purged or released from here.",
    current: :quarantine
end
