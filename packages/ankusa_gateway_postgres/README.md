# ankusa_gateway_postgres

The Postgres adapter for the Ankusa gateway's `table` authorizer: permissions
that already live in a customer's own tables become a gateway policy without a
denormalised copy.

```elixir
def deps do
  [
    {:ankusa_gateway, "~> 0.1"},
    {:ankusa_gateway_postgres, "~> 0.1"}
  ]
end
```

`Ankusa.Gateway.Postgres.Source` implements
`Ankusa.Gateway.Authz.Table.Source`. It runs the operator's own query and turns
every row into a permission row of `principal`, `action`, `space`, `prefix`
and `effect` — the join is the customer's, so a `users`/`groups`/`folders`
schema needs no export job:

```yaml
gateway:
  authz:
    authorizers:
      team:
        type: table
        mode: snapshot          # every refresh_ms; or lookup for one query per miss
        source:
          type: postgres
          url: postgres://permissions:${DB_PASSWORD}@db.internal:5432/permissions?sslmode=require
          query: SELECT * FROM gateway_permissions
          version_query: SELECT version FROM gateway_permissions_version
    policies:
      documents:
        mode: first
        steps: [team]
  spaces:
    docs:
      store: {type: s3, s3: {bucket: docs, region: eu-west-1}}
      policy: documents
```

`gateway_permissions` is a view the operator writes, one row per
`(principal, action, space, prefix)`; see `Ankusa.Gateway.Authz.Table` for the
row rules.

`version_query` lets a refresh skip the load while its one value is the same as
at the last load, so it has to change on every write to every table the view
reads, deletes included. `max(updated_at)` does not: a deleted row, or a change
to a table the view joins but the query does not name, leaves it where it was.
A counter that a trigger bumps when the transaction commits does:

```sql
CREATE TABLE gateway_permissions_version (version bigint NOT NULL);
INSERT INTO gateway_permissions_version VALUES (0);

GRANT SELECT ON gateway_permissions_version TO permissions;  -- the gateway's role

CREATE FUNCTION bump_gateway_permissions_version() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
  -- once per transaction, however many rows and tables it wrote
  IF current_setting('gateway.bumped', true) IS DISTINCT FROM 'on' THEN
    UPDATE gateway_permissions_version SET version = version + 1;
    PERFORM set_config('gateway.bumped', 'on', true);
  END IF;
  RETURN NULL;
END $$;

-- two per table the view reads (role_bindings, memberships, groups, ...):
CREATE CONSTRAINT TRIGGER role_bindings_version
  AFTER INSERT OR UPDATE OR DELETE ON role_bindings
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
  EXECUTE FUNCTION bump_gateway_permissions_version();

CREATE TRIGGER role_bindings_truncate_version
  AFTER TRUNCATE ON role_bindings
  FOR EACH STATEMENT EXECUTE FUNCTION bump_gateway_permissions_version();
```

The constraint trigger is deferred, so it fires at commit and the counter's row
lock is the last one a transaction takes. A statement-level trigger would take
it after each statement's own rows and hold it to commit, and two transactions
writing the same tables in different orders could then deadlock where they
would not without it. The counter moves when the data does, never before, which
is why it is a row and not a sequence (`nextval` is visible before the writer
commits). A `TRUNCATE` cannot fire a constraint trigger, so it has its own
statement-level one; it is rare, and the one write that locks the counter early.

A trigger runs with the privileges of the role that writes: without
`SECURITY DEFINER`, a writer that lacks `UPDATE` on the counter has its own
write fail with `permission denied`. With it the function runs as its owner,
the role that created it, which must own the counter or hold `UPDATE` on it.
Writers to those tables queue on the counter's one row for the length of their
commit, which suits a permissions schema and not a hot one.

Whatever the query, an unchanged version is trusted for `stale_after_ms`
(300 s by default) at most: the next refresh reads the rows again. Leave
`version_query` out and every refresh reads them.

`mode: lookup` instead sends one query per cache miss, with the
caller's identities, the action, the space and the key as `$1..$4` (never as
SQL text):

```yaml
          mode: lookup
          source:
            type: postgres
            hostname: db.internal
            database: permissions
            username: gateway
            password: ${DB_PASSWORD}
            lookup_query: |
              SELECT principal, action, space, prefix, effect
              FROM gateway_permissions
              WHERE principal = ANY($1) AND action IN ($2, '*')
                AND space IN ($3, '*')
                AND (prefix = '' OR $4 = prefix
                     OR (right(prefix, 1) = '/' AND starts_with($4, prefix)))
```

Match prefixes with `starts_with`, not `LIKE prefix || '%'`: a `_` or `%` in
a stored prefix is a wildcard to `LIKE`. The gateway also re-checks every row
a lookup returns (its principal, action, space and prefix must match the
request as a snapshot row would) and ignores the others, so a query that
returns too much never grants more.

Every statement runs inside a read-only transaction, and every connection is
TLS by default (off only for a loopback host). `pool_size`, `timeout_ms` and
`version_query` are described in the module's documentation.

## Development

```sh
docker compose up -d --wait   # Postgres on 127.0.0.1:5499
mix test
docker compose down -v
```
