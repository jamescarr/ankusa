defmodule Ankusa.RateLimiter.Store.Redis do
  @moduledoc """
  The fleet store in Redis: one tenant quota, one dedupe window and one set of
  runtime overrides and suspensions for every edge node that shares a
  `namespace`.

      fleet: %{
        store: {Ankusa.RateLimiter.Store.Redis,
                url: "redis://redis:6379", namespace: "ankusa:fleet", pool_size: 4},
        timeout_ms: 20
      },
      rate_limits: %{scope: :fleet, overrides: :fleet, default: %{rate: 10, burst: 20}},
      dedupe: %{scope: :fleet}

  It implements `Ankusa.RateLimiter.Store` (`hit/5`, `reset/3`, the four quota
  callbacks and the five policy callbacks) and `Ankusa.Dedupe.Store`
  (`settle/3`). `Ankusa.Edge.Fleet` calls the first two families,
  `Ankusa.Edge.RateLimiter` and `Ankusa.Edge.PolicySync` the policy callbacks.

  ## Options

    * `:url` (required) — the Redis URL
    * `:namespace` — key prefix, default `"ankusa:fleet:<instance>"`. Nodes share
      limits and dedupe **only if they use the same namespace** (and the same
      limits, which are read from each node's own config)
    * `:pool_size` — connections per node, default `4`. A request picks one by its
      pid, so a node's hooks pipeline over them instead of queueing on one socket

  ## Key layout

  | Key | Type | Contents |
  | --- | --- | --- |
  | `<ns>:rl:{<tenant>}:h` | string | the tenant's hook bucket: its GCRA theoretical arrival time, microseconds on Redis's clock; expires when the bucket is full again |
  | `<ns>:rl:{<tenant>}:b` | string | the tenant's byte bucket, same encoding |
  | `<ns>:dd:{<tenant>}:<len>:<source>:<key>` | string | `pending:<node>:<hook id>` (expires after `fleet.pending_ttl_ms`) or `committed:<hook id>` (expires after the source's dedupe TTL) |
  | `<ns>:qt:{<tenant>}:<window>` | hash | the tenant's period quota in one window (`d<day id>`, `m<month id>` or `manual`; ADR 0007 §10): `h` hooks and `b` body bytes counted, `c` when the count began (Redis's clock, milliseconds, written once by the hit that creates the key), `w` and `x` the warning's and the refusal's announcement (absent, a lease's deadline in milliseconds on Redis's clock, or `1` once announced); expires 2 days (`day`) or 32 days (`month`) after the count began, a `manual` key when it is reset |
  | `<ns>:{policy}:h` | hash | tenant → its record, the JSON of `{"limit": …, "suspension": …}` (`rate_limits.overrides: fleet`, ADR 0007 §10) |
  | `<ns>:{policy}:v` | string | the version counter: created at Redis's clock in milliseconds, then only incremented, one step per changed tenant |
  | `<ns>:{policy}:log` | sorted set | tenant → the version of its last change (a delete included): one member per tenant, and what a write is checked against (its `expected`) |
  | `<ns>:{policy}:id` | string | the store's id, a random value written with the counter |

  Every key of one hook carries the same `{<tenant>}` hash tag, so the one script
  that touches them is valid on a Redis Cluster; the four policy keys share the
  `{policy}` tag for the same reason. Time is Redis's own (`TIME` inside the
  script), so nodes with skewed clocks still share one bucket.

  ## One round trip

  `hit/5` is one `EVALSHA` for the whole hook: GCRA on every bucket, then the
  quota, then the event-key claim, then the writes. A denied bucket writes
  nothing and claims nothing; a quota over a cap counts nothing and claims
  nothing (it only takes the refusal's lease when that is free); a key that is
  already claimed spends no bucket and no quota. A hit without a quota sends no
  quota key and costs what it did before. The scripts are loaded with `SCRIPT LOAD`
  at boot, and a `NOSCRIPT` (Redis restarted) is answered with `EVAL`, which
  loads it again, inside the same call budget. `settle/3` pipelines a batch of
  claim outcomes the same way.

  ## Overrides and suspensions

  Under `rate_limits.overrides: :fleet` every tenant's runtime override and
  suspension is one record in `<ns>:{policy}:h`, which this module stores as it
  is given and never reads. Every policy script first creates what is missing:
  the counter `v` at Redis's clock in milliseconds and, with it, the id from a
  random value the caller passes, so a Redis that lost its data answers with
  another id and with versions that start above the ones it handed out before
  (as long as it had handed out fewer of them than milliseconds have passed
  since its counter was first created).

    * `policy_put_many/3` is one script. It first checks every entry: the
      tenant's `ZSCORE` on the log (none counts as 0) must not be above the
      entry's `expected`. When one is, it answers those tenants with their
      versions and records (`HMGET`) and writes nothing; the `INCRBY` comes
      after the check, so a refused write takes no version. Otherwise `INCRBY
      v n`, then the `i`-th of its `n` tenants is `HSET` or `HDEL` on the hash
      and `ZADD` on the log at the counter's old value plus `i`, so every
      change has a version of its own whichever node made it.
    * `policy_changes/4` is one script: `ZRANGEBYSCORE log (since +inf
      WITHSCORES LIMIT 0 limit`, `HMGET` for those tenants, and the id. A
      tenant rewritten many times is one member of the log, at its last
      version.
    * `policy_load/3` is one script per page: the id and the counter, read
      before `HSCAN … COUNT 1000` and `ZMSCORE` for the page's tenants. A change
      made during the scan has a version above the counter the first page
      read, so the changes read after the load see it.
    * `policy_import/3` is one script: `HSETNX` per tenant and, for each field
      it set, `ZADD` at a version of its own (`INCR v`).
    * `policy_forget/3` is `HDEL` and `ZREM` in one `MULTI`.

  `policy_load/3` needs `ZMSCORE`, Redis 6.2 or later.

  ## Budget

  Every command carries the caller's `timeout_ms` as Redix's own command timeout,
  so a Redis that answers in 300 ms holds a hook for `timeout_ms`, not 5 s.
  Connecting never blocks the boot (`sync_connect: false`): a node starts, and
  limits and dedupes per node, until Redis answers.
  """

  use Supervisor

  @behaviour Ankusa.RateLimiter.Store
  @behaviour Ankusa.Dedupe.Store

  @default_pool_size 4

  # The reply is `[code, value]`: 0 = a bucket denied (value: retry after, ms),
  # 1 = admitted and claimed (value: 1 when this charge reached the quota's warn
  # percent and took the warning's lease), 2 = a committed duplicate (value: its
  # hook id), 3 = claimed by a hook still in flight (value: retry after, ms, at
  # most the claim's hint), 4 = over the quota (value: 1 when this refusal took
  # the refusal's lease).
  #
  # KEYS: the buckets, the claim's key when the claim flag is 1, the quota's key
  # (last) when the quota flag is 1. ARGV: the bucket count, each bucket's
  # increment and capacity, the claim's four (flag, pending value, pending TTL,
  # hint), the quota's seven (flag, hooks cap, bytes cap, size, TTL, warn
  # percent, lease), `0` standing for "none".
  @hit_script """
  local function free(lease, now_ms)
    return lease == false or (lease ~= '1' and tonumber(lease) <= now_ms)
  end
  local n = tonumber(ARGV[1])
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
  local now_ms = math.floor(now / 1000)
  local tats = {}
  for i = 1, n do
    local inc = tonumber(ARGV[2 * i])
    local cap = tonumber(ARGV[2 * i + 1])
    local tat = tonumber(redis.call('GET', KEYS[i]) or '0')
    local new_tat = math.max(tat, now) + inc
    local allow_at = new_tat - cap
    if now < allow_at then
      return {0, math.max(1, math.ceil((allow_at - now) / 1000))}
    end
    tats[i] = new_tat
  end
  local base = 2 * n + 2
  local q = base + 4
  local qk, hcap, bcap, size
  if ARGV[q] == '1' then
    qk = KEYS[#KEYS]
    hcap = tonumber(ARGV[q + 1])
    bcap = tonumber(ARGV[q + 2])
    size = tonumber(ARGV[q + 3])
    local cur = redis.call('HMGET', qk, 'h', 'b')
    local h = tonumber(cur[1] or '0')
    local b = tonumber(cur[2] or '0')
    if (hcap > 0 and h + 1 > hcap) or (bcap > 0 and b + size > bcap) then
      if free(redis.call('HGET', qk, 'x'), now_ms) then
        redis.call('HSET', qk, 'x', string.format('%.0f', now_ms + tonumber(ARGV[q + 6])))
        local ttl = tonumber(ARGV[q + 4])
        if ttl > 0 and redis.call('PTTL', qk) == -1 then redis.call('PEXPIRE', qk, ttl) end
        return {4, 1}
      end
      return {4, 0}
    end
  end
  if ARGV[base] == '1' then
    local dk = KEYS[n + 1]
    if not redis.call('SET', dk, ARGV[base + 1], 'NX', 'PX', ARGV[base + 2]) then
      local cur = redis.call('GET', dk)
      if cur and string.sub(cur, 1, 10) == 'committed:' then
        return {2, string.sub(cur, 11)}
      end
      local hint = tonumber(ARGV[base + 3])
      local ttl = redis.call('PTTL', dk)
      if ttl < 1 or ttl > hint then ttl = hint end
      return {3, ttl}
    end
  end
  for i = 1, n do
    redis.call('SET', KEYS[i], string.format('%.0f', tats[i]), 'PX', math.ceil((tats[i] - now) / 1000) + 1)
  end
  if qk then
    redis.call('HSETNX', qk, 'c', string.format('%.0f', now_ms))
    local h = redis.call('HINCRBY', qk, 'h', 1)
    local b = redis.call('HINCRBY', qk, 'b', size)
    local ttl = tonumber(ARGV[q + 4])
    if ttl > 0 and redis.call('PTTL', qk) == -1 then redis.call('PEXPIRE', qk, ttl) end
    local warn = tonumber(ARGV[q + 5])
    if ((hcap > 0 and h * 100 >= hcap * warn) or (bcap > 0 and b * 100 >= bcap * warn))
        and free(redis.call('HGET', qk, 'w'), now_ms) then
      redis.call('HSET', qk, 'w', string.format('%.0f', now_ms + tonumber(ARGV[q + 6])))
      return {1, 1}
    end
  end
  return {1, 0}
  """

  # One admitted charge given back, never below zero. A count that is gone stays
  # gone: a refund creates no key.
  @refund_script """
  if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
  local cur = redis.call('HMGET', KEYS[1], 'h', 'b')
  local h = math.max(0, tonumber(cur[1] or '0') - 1)
  local b = math.max(0, tonumber(cur[2] or '0') - tonumber(ARGV[1]))
  redis.call('HSET', KEYS[1], 'h', string.format('%.0f', h), 'b', string.format('%.0f', b))
  return 1
  """

  # A crossing's announcement is committed (`w` or `x` becomes `1`), on a count
  # that still exists.
  @announced_script """
  if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
  redis.call('HSET', KEYS[1], ARGV[1], '1')
  return 1
  """

  # Promote (`p`): the key becomes committed unless another node's claim holds
  # it. Release (`r`): delete only this claim's own pending entry.
  @settle_script """
  local cur = redis.call('GET', KEYS[1])
  if ARGV[1] == 'p' then
    if cur == false or cur == ARGV[2] then
      redis.call('SET', KEYS[1], 'committed:' .. ARGV[3], 'PX', ARGV[4])
      return 1
    end
    return 0
  end
  if cur == ARGV[2] then
    redis.call('DEL', KEYS[1])
    return 1
  end
  return 0
  """

  @hit_sha :crypto.hash(:sha, @hit_script) |> Base.encode16(case: :lower)
  @settle_sha :crypto.hash(:sha, @settle_script) |> Base.encode16(case: :lower)
  @refund_sha :crypto.hash(:sha, @refund_script) |> Base.encode16(case: :lower)
  @announced_sha :crypto.hash(:sha, @announced_script) |> Base.encode16(case: :lower)

  # Every policy script's start: KEYS are the hash, the counter, the log and the
  # id (`policy_keys/1`), ARGV[1] a random id for a store that has none. The
  # counter is created at Redis's clock in milliseconds and the id with it, so a
  # store that lost its data answers with another id and with versions above the
  # ones it handed out before. `per/3` runs a command over any number of
  # members, 1 000 at a time (Lua's `unpack` is bounded).
  @policy_prelude """
  if redis.call('EXISTS', KEYS[2]) == 0 then
    local t = redis.call('TIME')
    local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    redis.call('SET', KEYS[2], string.format('%.0f', now_ms))
    redis.call('SET', KEYS[4], ARGV[1])
  elseif redis.call('EXISTS', KEYS[4]) == 0 then
    redis.call('SET', KEYS[4], ARGV[1])
  end
  local function per(command, key, members)
    local out = {}
    for i = 1, #members, 1000 do
      local chunk = {}
      for j = i, math.min(i + 999, #members) do chunk[#chunk + 1] = members[j] end
      local got = redis.call(command, key, unpack(chunk))
      for j = 1, #chunk do out[#out + 1] = got[j] end
    end
    return out
  end
  local function versions(scores, fallback)
    local out = {}
    for i = 1, #scores do
      if scores[i] then
        out[i] = string.format('%.0f', tonumber(scores[i]))
      else
        out[i] = fallback
      end
    end
    return out
  end
  """

  # ARGV after the id: `tenant`, `1` (set) or `0` (delete), `json` (empty for a
  # delete), `expected` per entry. Every entry is checked before any is
  # written: a tenant whose last change (its log score, none counting as 0) is
  # above its `expected` is a conflict. Any conflict returns the conflicting
  # tenants, their versions and their records (`nil` for none), with nothing
  # written and no version taken. Otherwise returns the counter after the
  # write: the i-th entry's version is `last - n + i`.
  @policy_put_script """
  #{@policy_prelude}
  local n = (#ARGV - 1) / 4
  local stale, stale_versions = {}, {}
  for i = 1, n do
    local tenant = ARGV[4 * i - 2]
    local score = redis.call('ZSCORE', KEYS[3], tenant)
    if score and tonumber(score) > tonumber(ARGV[4 * i + 1]) then
      stale[#stale + 1] = tenant
      stale_versions[#stale_versions + 1] = string.format('%.0f', tonumber(score))
    end
  end
  if #stale > 0 then
    return {stale, stale_versions, per('HMGET', KEYS[1], stale)}
  end
  local last = redis.call('INCRBY', KEYS[2], n)
  local first = last - n
  for i = 1, n do
    local tenant = ARGV[4 * i - 2]
    if ARGV[4 * i - 1] == '1' then
      redis.call('HSET', KEYS[1], tenant, ARGV[4 * i])
    else
      redis.call('HDEL', KEYS[1], tenant)
    end
    redis.call('ZADD', KEYS[3], string.format('%.0f', first + i), tenant)
  end
  return string.format('%.0f', last)
  """

  # ARGV after the id: `since`, `limit`. Returns the id, then the tenants, their
  # versions and their records (`nil` for a delete), lowest version first.
  @policy_changes_script """
  #{@policy_prelude}
  local rows = redis.call('ZRANGEBYSCORE', KEYS[3], '(' .. ARGV[2], '+inf',
    'WITHSCORES', 'LIMIT', 0, ARGV[3])
  local tenants, scores = {}, {}
  for i = 1, #rows, 2 do
    tenants[#tenants + 1] = rows[i]
    scores[#scores + 1] = rows[i + 1]
  end
  return {redis.call('GET', KEYS[4]), tenants, versions(scores, '0'),
    per('HMGET', KEYS[1], tenants)}
  """

  # ARGV after the id: the `HSCAN` cursor and count. Returns the id and the
  # counter as they were before this page was read, the next cursor, then the
  # page's tenants, records and versions.
  @policy_load_script """
  #{@policy_prelude}
  local id = redis.call('GET', KEYS[4])
  local counter = redis.call('GET', KEYS[2])
  local page = redis.call('HSCAN', KEYS[1], ARGV[2], 'COUNT', ARGV[3])
  local tenants, records = {}, {}
  for i = 1, #page[2], 2 do
    tenants[#tenants + 1] = page[2][i]
    records[#records + 1] = page[2][i + 1]
  end
  return {id, counter, page[1], tenants, records,
    versions(per('ZMSCORE', KEYS[3], tenants), counter)}
  """

  # ARGV after the id: `tenant`, `json` per entry. Sets a record only where the
  # hash has none, each with a version of its own; returns how many it set.
  @policy_import_script """
  #{@policy_prelude}
  local n = 0
  for i = 2, #ARGV, 2 do
    if redis.call('HSETNX', KEYS[1], ARGV[i], ARGV[i + 1]) == 1 then
      local version = redis.call('INCR', KEYS[2])
      redis.call('ZADD', KEYS[3], string.format('%.0f', version), ARGV[i])
      n = n + 1
    end
  end
  return n
  """

  @policy_put_sha :crypto.hash(:sha, @policy_put_script) |> Base.encode16(case: :lower)
  @policy_changes_sha :crypto.hash(:sha, @policy_changes_script) |> Base.encode16(case: :lower)
  @policy_load_sha :crypto.hash(:sha, @policy_load_script) |> Base.encode16(case: :lower)
  @policy_import_sha :crypto.hash(:sha, @policy_import_script) |> Base.encode16(case: :lower)

  # A load page's `HSCAN` count.
  @policy_page 1_000

  # The most a `pending` answer tells a sender to wait: a claim normally settles
  # in milliseconds.
  @pending_hint_ms 1_000

  # ── process ─────────────────────────────────────────────────────────────────

  @spec start_link(keyword()) :: Supervisor.on_start()
  @impl Ankusa.RateLimiter.Store
  def start_link(opts) do
    instance = Keyword.fetch!(opts, :instance)
    Supervisor.start_link(__MODULE__, instance, name: Ankusa.via(instance, :fleet_store_sup))
  end

  @impl Supervisor
  def init(instance) do
    {url, _namespace, pool_size} = settings(instance)

    # A killed predecessor's connections may still hold the names this one's
    # need (`Ankusa.Redis.Predecessors`).
    Ankusa.Redis.Predecessors.await_exit(
      instance,
      for(index <- 0..(pool_size - 1), do: {:fleet_redis, index})
    )

    # The children's start arguments are printed by this supervisor's reports:
    # the password travels as an MFA read back on connect, never in the spec.
    redis = Ankusa.Redis.Options.start_opts(url, {__MODULE__, :password, [instance]})

    connections =
      for index <- 0..(pool_size - 1) do
        Supervisor.child_spec(
          {Redix, redis ++ [name: conn(instance, index), sync_connect: false]},
          id: {:redix, index}
        )
      end

    loader = %{
      id: :load_scripts,
      start: {Task, :start_link, [fn -> load_scripts(instance) end]},
      restart: :temporary
    }

    Supervisor.init(connections ++ [loader], strategy: :one_for_one)
  end

  @doc false
  # Redix calls this on every connect.
  @spec password(atom()) :: String.t() | nil
  def password(instance) do
    {url, _namespace, _pool_size} = settings(instance)
    Ankusa.Redis.Options.password(url)
  end

  # `SCRIPT LOAD` once the first connection is up, so the first hooks are
  # `EVALSHA` hits. Best effort: a `NOSCRIPT` loads it through `EVAL` anyway.
  defp load_scripts(instance, attempts \\ 30) do
    results =
      for script <- [
            @hit_script,
            @settle_script,
            @refund_script,
            @announced_script,
            @policy_put_script,
            @policy_changes_script,
            @policy_load_script,
            @policy_import_script
          ] do
        Redix.command(conn(instance, 0), ["SCRIPT", "LOAD", script], timeout: 1_000)
      end

    if Enum.any?(results, &match?({:error, _}, &1)) and attempts > 1 do
      Process.sleep(1_000)
      load_scripts(instance, attempts - 1)
    else
      :ok
    end
  end

  defp settings(instance) do
    {_module, opts} = Ankusa.config(instance).fleet.store

    {Keyword.fetch!(opts, :url), Keyword.get(opts, :namespace) || "ankusa:fleet:#{instance}",
     Keyword.get(opts, :pool_size, @default_pool_size)}
  end

  defp conn(instance, index), do: Ankusa.via(instance, {:fleet_redis, index})

  defp pick(instance, pool_size), do: conn(instance, :erlang.phash2(self(), pool_size))

  # ── Ankusa.RateLimiter.Store ────────────────────────────────────────────────

  @impl Ankusa.RateLimiter.Store
  def hit(instance, charges, quota, claim, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)

    {bucket_keys, bucket_args} =
      charges
      |> Enum.map(fn {kind, tenant, increment, capacity} ->
        {bucket_key(namespace, kind, tenant), [increment, capacity]}
      end)
      |> Enum.unzip()

    {claim_keys, claim_args} = claim_parts(namespace, claim)
    {quota_keys, quota_args} = quota_parts(namespace, quota)
    keys = bucket_keys ++ claim_keys ++ quota_keys

    args =
      Enum.map([length(bucket_keys) | List.flatten(bucket_args)], &to_string/1) ++
        claim_args ++ quota_args

    case eval(pick(instance, pool_size), @hit_sha, @hit_script, keys, args, timeout_ms) do
      {:ok, [0, ms]} -> {:rate_limited, ms}
      {:ok, [1, 0]} -> :ok
      {:ok, [1, 1]} -> {:ok, :warning}
      {:ok, [2, hook_id]} -> {:duplicate, hook_id}
      {:ok, [3, ms]} -> {:pending, ms}
      {:ok, [4, 1]} -> {:quota_exceeded, true}
      {:ok, [4, 0]} -> {:quota_exceeded, false}
      {:ok, other} -> {:error, {:unexpected_reply, other}}
      {:error, reason} -> {:error, reason}
    end
  end

  @impl Ankusa.RateLimiter.Store
  def quota_refund(instance, %{tenant: tenant, window: window, size: size}, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    keys = [quota_key(namespace, tenant, window)]
    args = [Integer.to_string(size)]

    case eval(pick(instance, pool_size), @refund_sha, @refund_script, keys, args, timeout_ms) do
      {:ok, _refunded} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @impl Ankusa.RateLimiter.Store
  def quota_usage(instance, tenant, window, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    command = ["HMGET", quota_key(namespace, tenant, window), "h", "b", "c"]

    case Redix.command(pick(instance, pool_size), command, timeout: timeout_ms) do
      {:ok, [hooks, bytes, counted_since]} ->
        {:ok, %{hooks: count(hooks), bytes: count(bytes), counted_since: since(counted_since)}}

      {:ok, other} ->
        {:error, {:unexpected_reply, other}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl Ankusa.RateLimiter.Store
  def quota_reset(instance, tenant, window, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    command = ["DEL", quota_key(namespace, tenant, window)]

    case Redix.command(pick(instance, pool_size), command, timeout: timeout_ms) do
      {:ok, _deleted} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @impl Ankusa.RateLimiter.Store
  def quota_announced(instance, tenant, window, threshold, timeout_ms)
      when threshold in [:warning, :exceeded] do
    {_url, namespace, pool_size} = settings(instance)
    keys = [quota_key(namespace, tenant, window)]
    args = [if(threshold == :warning, do: "w", else: "x")]

    case eval(
           pick(instance, pool_size),
           @announced_sha,
           @announced_script,
           keys,
           args,
           timeout_ms
         ) do
      {:ok, _marked} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @impl Ankusa.RateLimiter.Store
  def reset(instance, tenant, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    keys = [bucket_key(namespace, :hooks, tenant), bucket_key(namespace, :bytes, tenant)]

    case Redix.command(pick(instance, pool_size), ["DEL" | keys], timeout: timeout_ms) do
      {:ok, _deleted} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  # ── overrides and suspensions (rate_limits.overrides: fleet) ────────────────

  @impl Ankusa.RateLimiter.Store
  def policy_put_many(_instance, [], _timeout_ms), do: {:ok, []}

  def policy_put_many(instance, entries, timeout_ms) do
    args =
      Enum.flat_map(entries, fn
        {tenant, nil, expected} -> [tenant, "0", "", Integer.to_string(expected)]
        {tenant, json, expected} -> [tenant, "1", json, Integer.to_string(expected)]
      end)

    case policy_eval(instance, @policy_put_sha, @policy_put_script, args, timeout_ms) do
      {:ok, last} when is_binary(last) ->
        last = String.to_integer(last)
        {:ok, Enum.to_list((last - length(entries) + 1)..last//1)}

      {:ok, [tenants, versions, records]} when is_list(tenants) ->
        {:conflict,
         Enum.zip_with([tenants, records, versions], fn [tenant, record, version] ->
           {tenant, record, String.to_integer(version)}
         end)}

      other ->
        policy_error(other)
    end
  end

  @impl Ankusa.RateLimiter.Store
  def policy_changes(instance, since, limit, timeout_ms) do
    args = [Integer.to_string(since), Integer.to_string(limit)]

    case policy_eval(instance, @policy_changes_sha, @policy_changes_script, args, timeout_ms) do
      {:ok, [id, tenants, versions, records]} when is_binary(id) ->
        {:ok, id,
         Enum.zip_with([tenants, records, versions], fn [tenant, record, version] ->
           {tenant, record, String.to_integer(version)}
         end)}

      other ->
        policy_error(other)
    end
  end

  @impl Ankusa.RateLimiter.Store
  def policy_load(instance, cursor, timeout_ms) do
    args = [cursor || "0", Integer.to_string(@policy_page)]

    case policy_eval(instance, @policy_load_sha, @policy_load_script, args, timeout_ms) do
      {:ok, [id, counter, next, tenants, records, versions]} when is_binary(id) ->
        page =
          Enum.zip_with([tenants, records, versions], fn [tenant, record, version] ->
            {tenant, record, String.to_integer(version)}
          end)

        {:ok, id, page, if(next == "0", do: :done, else: next), String.to_integer(counter)}

      other ->
        policy_error(other)
    end
  end

  @impl Ankusa.RateLimiter.Store
  def policy_import(_instance, [], _timeout_ms), do: {:ok, 0}

  def policy_import(instance, entries, timeout_ms) do
    args = Enum.flat_map(entries, fn {tenant, json} -> [tenant, json] end)

    case policy_eval(instance, @policy_import_sha, @policy_import_script, args, timeout_ms) do
      {:ok, imported} when is_integer(imported) -> {:ok, imported}
      other -> policy_error(other)
    end
  end

  @impl Ankusa.RateLimiter.Store
  def policy_forget(instance, tenant, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    [hash, _counter, log, _id] = policy_keys(namespace)
    commands = [["HDEL", hash, tenant], ["ZREM", log, tenant]]

    case Redix.transaction_pipeline(pick(instance, pool_size), commands, timeout: timeout_ms) do
      {:ok, replies} -> first_error(replies)
      {:error, reason} -> {:error, reason}
    end
  end

  # Every policy script takes the four keys and, first, a fresh id for a store
  # that has none.
  defp policy_eval(instance, sha, script, args, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    seed = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    eval(
      pick(instance, pool_size),
      sha,
      script,
      policy_keys(namespace),
      [seed | args],
      timeout_ms
    )
  end

  defp policy_error({:error, reason}), do: {:error, reason}
  defp policy_error({:ok, other}), do: {:error, {:unexpected_reply, other}}

  defp policy_keys(namespace) do
    prefix = "#{namespace}:{policy}"
    ["#{prefix}:h", "#{prefix}:v", "#{prefix}:log", "#{prefix}:id"]
  end

  # ── Ankusa.Dedupe.Store ─────────────────────────────────────────────────────

  @impl Ankusa.Dedupe.Store
  def settle(_instance, [], _timeout_ms), do: :ok

  def settle(instance, ops, timeout_ms) do
    {_url, namespace, pool_size} = settings(instance)
    conn = pick(instance, pool_size)
    calls = Enum.map(ops, &settle_call(namespace, &1))

    deadline = now_ms() + timeout_ms

    with {:ok, replies} <- pipeline(conn, calls, @settle_sha, deadline) do
      replies =
        if Enum.any?(replies, &noscript?/1),
          do: pipeline_eval(conn, calls, @settle_script, deadline),
          else: {:ok, replies}

      case replies do
        {:ok, results} -> first_error(results)
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp settle_call(namespace, {:promote, claim, hook_id}) do
    {[claim_key(namespace, claim)],
     ["p", pending_value(claim), hook_id, Integer.to_string(claim.ttl_ms)]}
  end

  defp settle_call(namespace, {:release, claim}) do
    {[claim_key(namespace, claim)], ["r", pending_value(claim), "", "0"]}
  end

  defp pipeline(conn, calls, sha, deadline) do
    commands =
      Enum.map(calls, fn {keys, args} ->
        ["EVALSHA", sha, Integer.to_string(length(keys)) | keys ++ args]
      end)

    Redix.pipeline(conn, commands, timeout: remaining(deadline))
  end

  defp pipeline_eval(conn, calls, script, deadline) do
    commands =
      Enum.map(calls, fn {keys, args} ->
        ["EVAL", script, Integer.to_string(length(keys)) | keys ++ args]
      end)

    Redix.pipeline(conn, commands, timeout: remaining(deadline))
  end

  defp first_error(results) do
    case Enum.find(results, &match?(%Redix.Error{}, &1)) do
      nil -> :ok
      %Redix.Error{} = error -> {:error, error}
    end
  end

  defp noscript?(%Redix.Error{message: "NOSCRIPT" <> _}), do: true
  defp noscript?(_reply), do: false

  # ── helpers ─────────────────────────────────────────────────────────────────

  # `EVALSHA`, and `EVAL` when Redis has not got the script (it restarted, or a
  # `SCRIPT FLUSH`): one budget for both.
  defp eval(conn, sha, script, keys, args, timeout_ms) do
    deadline = now_ms() + timeout_ms
    numkeys = Integer.to_string(length(keys))

    case Redix.command(conn, ["EVALSHA", sha, numkeys | keys ++ args], timeout: timeout_ms) do
      {:error, %Redix.Error{message: "NOSCRIPT" <> _}} ->
        Redix.command(conn, ["EVAL", script, numkeys | keys ++ args],
          timeout: remaining(deadline)
        )

      other ->
        other
    end
  end

  defp remaining(deadline), do: max(1, deadline - now_ms())
  defp now_ms, do: System.monotonic_time(:millisecond)

  defp bucket_key(namespace, :hooks, tenant), do: "#{namespace}:rl:{#{tenant}}:h"
  defp bucket_key(namespace, :bytes, tenant), do: "#{namespace}:rl:{#{tenant}}:b"

  defp claim_key(namespace, %{tenant: tenant, source_id: source_id, key: key}),
    do: "#{namespace}:dd:{#{tenant}}:#{byte_size(source_id)}:#{source_id}:#{key}"

  defp pending_value(%{node: node, hook_id: hook_id}), do: "pending:#{node}:#{hook_id}"

  defp quota_key(namespace, tenant, window), do: "#{namespace}:qt:{#{tenant}}:#{window}"

  defp quota_parts(_namespace, nil), do: {[], ["0", "0", "0", "0", "0", "0", "0"]}

  defp quota_parts(namespace, quota) do
    {[quota_key(namespace, quota.tenant, quota.window)],
     [
       "1",
       cap(quota.hooks),
       cap(quota.bytes),
       Integer.to_string(quota.size),
       cap(quota.ttl_ms),
       Integer.to_string(quota.warn_percent),
       Integer.to_string(quota.lease_ms)
     ]}
  end

  # `0` is "none" to the script.
  defp cap(nil), do: "0"
  defp cap(value), do: Integer.to_string(value)

  defp count(nil), do: 0
  defp count(value), do: String.to_integer(value)

  defp since(nil), do: nil
  defp since(value), do: String.to_integer(value)

  defp claim_parts(_namespace, nil), do: {[], ["0", "", "0", "0"]}

  defp claim_parts(namespace, claim) do
    {[claim_key(namespace, claim)],
     [
       "1",
       pending_value(claim),
       Integer.to_string(claim.pending_ttl_ms),
       Integer.to_string(@pending_hint_ms)
     ]}
  end
end
