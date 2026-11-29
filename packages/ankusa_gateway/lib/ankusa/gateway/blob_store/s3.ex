defmodule Ankusa.Gateway.BlobStore.S3 do
  @moduledoc """
  `Ankusa.Gateway.BlobStore` backed by S3 or any S3-compatible endpoint (MinIO,
  Cloudflare R2, or the `floci` emulator in `docker-compose.integration.yml`).

  Requests are signed with
  [`aws_signature`](https://hex.pm/packages/aws_signature) — the SigV4
  implementation behind the official aws-elixir SDK — and sent with
  [`Req`](https://hex.pm/packages/req). Signing is exactly the kind of code not
  to hand-roll: a canonicalization bug is invisible until it fails in
  production, and the failure mode is a signature mismatch on someone else's
  infrastructure.

  opts:

    * `:bucket`            — required
    * `:region`            — required, e.g. `"us-east-1"`
    * `:access_key_id`, `:secret_access_key`, `:session_token` — static
                              credentials. Without them the chain in
                              `Ankusa.Gateway.AWS.Credentials` runs: the
                              `AWS_*` environment, web identity (IRSA), then
                              the EC2 instance role (IMDSv2)
    * `:endpoint`          — default `"https://s3.\#{region}.amazonaws.com"`;
                              point at `http://localhost:4566` for floci/MinIO
    * `:timeout_ms`        — default `10_000`, for both connect and response of one
                              request that carries at most 1 MiB
    * `:upload_timeout_ms`, `:op_deadline_ms`, `:multipart_threshold_bytes`,
      `:multipart_part_bytes`, `:breaker_*`, `:pool_*` — one deadline per
                              operation, multipart above a size, a breaker per
                              bucket and a connection pool per endpoint. See
                              `Ankusa.Gateway.BlobStore.Options`
    * `:req_options`       — transport options for the HTTP client, e.g. a
                              custom Finch pool (`finch: [name: MyFinch]`), a
                              proxy (via `:connect_options`), or `plug:` for
                              `Req.Test` in tests. See `Ankusa.Gateway.HttpClient` —
                              an allowlist, because a redirected or re-tuned
                              request would no longer match its signature.
    * `:retries`           — default `2`: extra attempts after a transport
                              error or a `408`/`429`/`5xx`, each re-signed,
                              jittered, `Retry-After` honoured. See
                              `Ankusa.Gateway.BlobStore.Retry`
    * `:sse`               — `%{type: :aes256}` or `%{type: :kms, key_id: arn}`:
                              server-side encryption, sent (and signed) as
                              `x-amz-server-side-encryption` on every `put/4`.
                              See `Ankusa.Gateway.BlobStore.SSE`

  `put_if_absent/4` sends `If-None-Match: *` (a `412`/`409` is `:already_exists`);
  every `PUT` carries `x-amz-checksum-sha256` and a `GET` verifies it
  (`Ankusa.Gateway.BlobStore.Checksum`); a body over `multipart_threshold_bytes` is a
  multipart upload (create, parts each with `Content-MD5`, complete, abort on
  failure).

  ## Object operations

  `head_object/3`, `get_object/3`, `put_object/4`, `delete_object/3` and
  `list_page/3` — the gateway's objects API — speak S3's own vocabulary: an
  object's version is its `ETag` with the quotes stripped, `if: {:version, v}`
  is `If-Match: "<v>"`, `if: :absent` is `If-None-Match: *`, a read `:range` is
  a `Range: bytes=first-last` request, and stored metadata is the
  `x-amz-meta-*` headers. A `put_object/4` above `multipart_threshold_bytes`
  carries the content type and metadata on `CreateMultipartUpload` and the
  condition on `CompleteMultipartUpload`, whose `<ETag>` is the version
  returned; `list_page/3` is one ListObjectsV2 page.

  Addressing is always path-style (`{endpoint}/{bucket}/{key}`) — the one
  scheme every target (AWS, MinIO, R2, floci) accepts unambiguously.

  ## Local dev

      Ankusa.Gateway.Config.new(
        claim_check: [
          blob_stores: [
            {Ankusa.Gateway.BlobStore.S3,
             bucket: "ankusa-segments-dev",
             region: "us-east-1",
             endpoint: "http://localhost:4566",
             access_key_id: "test",
             secret_access_key: "test"}
          ]
        ]
      )

  `docker compose -f docker-compose.integration.yml up -d floci s3-bootstrap` brings up
  the emulator and creates the bucket.
  """

  @behaviour Ankusa.Gateway.BlobStore

  # :xmerl ships with OTP and is declared in mix.exs's extra_applications, but
  # Elixir's compile-time xref pass can warn on :xmerl_scan/:xmerl_xpath calls
  # depending on module compile order in a fresh build (the app isn't loaded
  # yet at that point in the parallel compile) — a known false positive for
  # OTP stdlib apps that aren't themselves Mix dependencies.
  @compile {:no_warn_undefined, [:xmerl_scan, :xmerl_xpath]}

  alias Ankusa.Gateway.BlobStore
  alias Ankusa.Gateway.BlobStore.{Checksum, HTTP, Options, SSE}

  @impl true
  def put(instance, key, data, opts), do: write(instance, key, data, opts, false)

  @impl true
  def put_if_absent(instance, key, data, opts) do
    case write(instance, key, data, opts, true) do
      {:error, :already_exists} -> BlobStore.same_object(__MODULE__, instance, key, data, opts)
      other -> other
    end
  end

  @impl true
  def get(instance, key, opts) do
    opts = Options.with_deadline(opts)
    headers = [{"x-amz-checksum-mode", "ENABLED"}]

    case request(instance, opts, :small, :get, object_url(opts, key), nil, headers) do
      {:ok, status, headers, body} when status in 200..299 ->
        Checksum.check_response(headers, body, :sha256, ["x-amz-checksum-sha256"])

      other ->
        HTTP.reply(other)
    end
  end

  @impl true
  def get_range(instance, key, offset, length, opts) do
    opts = Options.with_deadline(opts)
    headers = [{"range", "bytes=#{offset}-#{offset + length - 1}"}]
    HTTP.reply(request(instance, opts, :small, :get, object_url(opts, key), nil, headers))
  end

  @impl true
  def delete(instance, key, opts) do
    opts = Options.with_deadline(opts)
    _ = request(instance, opts, :small, :delete, object_url(opts, key), nil, [])
    :ok
  end

  # ListObjectsV2 pages hold at most 1,000 keys: follow the continuation token
  # to the end, each page under a deadline of its own. A failed page fails the
  # listing — a short list would read as "these are all the keys".
  @impl true
  def list(instance, prefix, opts), do: list_pages(instance, opts, prefix, nil, [])

  defp list_pages(instance, opts, prefix, token, acc) do
    query =
      [{"list-type", "2"}, {"prefix", prefix}] ++
        if(token, do: [{"continuation-token", token}], else: [])

    url = endpoint(opts) <> "/" <> bucket(opts) <> "?" <> URI.encode_query(query, :rfc3986)
    page_opts = Options.with_deadline(opts)

    with {:ok, body} <- HTTP.reply(request(instance, page_opts, :small, :get, url, nil, [])),
         {:ok, keys, next} <- parse_list_page(body) do
      acc = [keys | acc]

      case next do
        nil -> {:ok, acc |> Enum.reverse() |> Enum.concat() |> Enum.sort()}
        token -> list_pages(instance, opts, prefix, token, acc)
      end
    end
  end

  # ── objects (Ankusa.Gateway.BlobStore's optional callbacks) ───────────────────────

  @impl true
  def head_object(instance, key, opts) do
    opts = Options.with_deadline(opts)

    case request(instance, opts, :small, :head, object_url(opts, key), nil, []) do
      {:ok, status, headers, _body} when status in 200..299 ->
        {:ok, object_meta(headers, nil)}

      other ->
        HTTP.object_reply(other, nil)
    end
  end

  @impl true
  def get_object(instance, key, opts) do
    condition = Keyword.get(opts, :if)
    range = Keyword.get(opts, :range)
    max_bytes = Keyword.get(opts, :max_bytes)
    opts = opts |> Options.with_deadline() |> limit_response(max_bytes)

    case request(
           instance,
           opts,
           :bulk,
           :get,
           object_url(opts, key),
           nil,
           read_headers(range, condition)
         ) do
      {:ok, status, _headers, {:truncated, _read}} when status in 200..299 ->
        {:error, :too_large}

      {:ok, status, headers, body} when status in 200..299 ->
        with :ok <- read_checksum(range, headers, body) do
          {:ok, object_meta(headers, body), body}
        end

      other ->
        HTTP.object_reply(other, condition)
    end
  end

  @impl true
  def put_object(instance, key, data, opts) do
    opts = Options.with_deadline(opts)
    size = IO.iodata_length(data)
    condition = Keyword.get(opts, :if)

    if size > Options.get(opts, :multipart_threshold_bytes),
      do: big_object(instance, opts, key, IO.iodata_to_binary(data), condition),
      else: small_object(instance, opts, key, data, size, condition)
  end

  @impl true
  def delete_object(instance, key, opts) do
    opts = Options.with_deadline(opts)

    case request(instance, opts, :small, :delete, object_url(opts, key), nil, []) do
      {:ok, status, _headers, _body} when status in 200..299 -> :ok
      {:ok, 404, _headers, _body} -> :ok
      other -> HTTP.reply(other)
    end
  end

  @impl true
  def list_page(instance, prefix, opts) do
    opts = Options.with_deadline(opts)
    cursor = Keyword.get(opts, :cursor)
    delimiter = Keyword.get(opts, :delimiter)
    limit = Keyword.get(opts, :limit, 1000)

    query =
      [{"list-type", "2"}, {"prefix", prefix}, {"max-keys", Integer.to_string(limit)}] ++
        if(delimiter, do: [{"delimiter", delimiter}], else: []) ++
        if(cursor, do: [{"continuation-token", cursor}], else: [])

    url = endpoint(opts) <> "/" <> bucket(opts) <> "?" <> URI.encode_query(query, :rfc3986)

    with {:ok, body} <- HTTP.reply(request(instance, opts, :small, :get, url, nil, [])),
         do: parse_object_page(body)
  end

  defp object_meta(headers, body) do
    %{
      size: HTTP.object_size(headers) || length_or_zero(body),
      version: HTTP.version(HTTP.header(headers, "etag")) || "",
      content_type: HTTP.header(headers, "content-type"),
      last_modified: HTTP.http_date(HTTP.header(headers, "last-modified")),
      metadata: HTTP.metadata(headers, "x-amz-meta-")
    }
  end

  defp length_or_zero(nil), do: 0
  defp length_or_zero(body), do: byte_size(body)

  # A ranged read has no whole-object digest to check, and the checksum mode
  # header would make S3 compute one it does not need.
  defp read_headers(range, condition) do
    condition_headers(condition) ++
      if(range, do: [HTTP.range_header(range)], else: [{"x-amz-checksum-mode", "ENABLED"}])
  end

  defp read_checksum(range, _headers, _body) when not is_nil(range), do: :ok

  defp read_checksum(nil, headers, body) do
    case Checksum.check_response(headers, body, :sha256, ["x-amz-checksum-sha256"]) do
      {:ok, _body} -> :ok
      {:error, _reason} = error -> error
    end
  end

  defp small_object(instance, opts, key, data, size, condition) do
    headers = SSE.headers(opts, :s3) ++ object_headers(opts) ++ condition_headers(condition)

    case request(instance, opts, Options.kind(size), :put, object_url(opts, key), data, headers) do
      {:ok, status, response_headers, _body} when status in 200..299 ->
        object_version(response_headers)

      other ->
        HTTP.object_reply(other, condition)
    end
  end

  defp big_object(instance, opts, key, data, condition) do
    upload_opts = %{
      start_headers: SSE.headers(opts, :s3) ++ object_headers(opts),
      condition: condition,
      exists_statuses: []
    }

    case upload(instance, opts, key, data, upload_opts) do
      {:ok, nil} -> {:error, :missing_version}
      other -> other
    end
  end

  defp object_headers(opts) do
    [{"content-type", content_type(opts)} | meta_headers(Keyword.get(opts, :metadata) || %{})]
  end

  defp content_type(opts), do: Keyword.get(opts, :content_type, "application/octet-stream")

  defp meta_headers(metadata) do
    for {name, value} <- metadata do
      {"x-amz-meta-" <> String.downcase(to_string(name)), to_string(value)}
    end
  end

  defp condition_headers(nil), do: []
  defp condition_headers(:absent), do: [{"if-none-match", "*"}]
  defp condition_headers({:version, version}), do: [{"if-match", ~s("#{version}")}]

  defp object_version(headers) do
    case HTTP.version(HTTP.header(headers, "etag")) do
      nil -> {:error, :missing_version}
      version -> {:ok, version}
    end
  end

  # A capped body: the HTTP client stops reading past `max` bytes and reports
  # the body as `{:truncated, read}`, which `get_object/3` answers `:too_large`.
  defp limit_response(opts, nil), do: opts

  defp limit_response(opts, max_bytes) do
    req_options =
      opts |> Keyword.get(:req_options, []) |> Keyword.put(:max_response_bytes, max_bytes)

    Keyword.put(opts, :req_options, req_options)
  end

  # ── writes ────────────────────────────────────────────────────────────────

  defp write(instance, key, data, opts, conditional?) do
    opts = Options.with_deadline(opts)
    size = IO.iodata_length(data)

    if size > Options.get(opts, :multipart_threshold_bytes),
      do: multipart(instance, opts, key, IO.iodata_to_binary(data), conditional?),
      else: single(instance, opts, key, data, size, conditional?)
  end

  defp single(instance, opts, key, data, size, conditional?) do
    condition = if conditional?, do: :absent, else: nil

    headers =
      SSE.headers(opts, :s3) ++
        [{"x-amz-checksum-sha256", Checksum.sha256_base64(data)}] ++
        condition_headers(condition)

    instance
    |> request(opts, Options.kind(size), :put, object_url(opts, key), data, headers)
    |> HTTP.write_reply(exists_statuses(conditional?))
  end

  # S3 answers a failed `If-None-Match` with 412, and a conflicting concurrent
  # conditional write with 409.
  defp exists_statuses(true), do: [409, 412]
  defp exists_statuses(false), do: []

  # Create, upload each part (its own `Content-MD5`; an `upload_timeout_ms` per
  # part, all inside the operation's one deadline), complete; abort on any
  # failure so no orphan parts are billed.
  defp multipart(instance, opts, key, data, conditional?) do
    upload_opts = %{
      start_headers: SSE.headers(opts, :s3),
      condition: if(conditional?, do: :absent, else: nil),
      exists_statuses: exists_statuses(conditional?)
    }

    case upload(instance, opts, key, data, upload_opts) do
      {:ok, _version} -> :ok
      {:error, _reason} = error -> error
    end
  end

  defp upload(instance, opts, key, data, upload_opts) do
    url = object_url(opts, key)
    parts = HTTP.chunks(data, Options.get(opts, :multipart_part_bytes))

    case create_upload(instance, opts, url, upload_opts.start_headers) do
      {:ok, upload_id} ->
        with {:ok, etags} <- upload_parts(instance, opts, url, upload_id, parts),
             {:ok, version} <-
               complete_upload(instance, opts, url, upload_id, etags, upload_opts) do
          {:ok, version}
        else
          {:error, _reason} = error ->
            abort_upload(instance, opts, url, upload_id)
            error
        end

      {:error, _reason} = error ->
        error
    end
  end

  defp create_upload(instance, opts, url, headers) do
    result = request(instance, opts, :small, :post, url <> "?uploads=", "", headers)

    with {:ok, body} <- HTTP.reply(result) do
      case parse_upload_id(body) do
        nil -> {:error, :upload_unreadable}
        id -> {:ok, id}
      end
    end
  end

  defp upload_parts(instance, opts, url, upload_id, parts) do
    parts
    |> Enum.with_index(1)
    |> Enum.reduce_while({:ok, []}, fn {part, number}, {:ok, etags} ->
      query = URI.encode_query([{"partNumber", number}, {"uploadId", upload_id}], :rfc3986)
      headers = [{"content-md5", Checksum.md5_base64(part)}]

      case request(instance, opts, :bulk, :put, url <> "?" <> query, part, headers) do
        {:ok, status, headers, _body} when status in 200..299 ->
          case Checksum.first(headers, "etag") do
            nil -> {:halt, {:error, :part_without_etag}}
            etag -> {:cont, {:ok, [{number, etag} | etags]}}
          end

        other ->
          {:halt, HTTP.write_reply(other, [])}
      end
    end)
    |> case do
      {:ok, etags} -> {:ok, Enum.reverse(etags)}
      error -> error
    end
  end

  defp complete_upload(instance, opts, url, upload_id, etags, upload_opts) do
    xml = complete_xml(etags)
    headers = [{"content-type", "application/xml"}] ++ condition_headers(upload_opts.condition)
    complete_url = url <> "?" <> URI.encode_query([{"uploadId", upload_id}], :rfc3986)

    case request(instance, opts, :small, :post, complete_url, xml, headers) do
      # S3 can answer 200 and put the failure in the body.
      {:ok, status, response_headers, body} when status in 200..299 ->
        if String.contains?(body, "<Error>") do
          {:error, {:status, status, body}}
        else
          {:ok, completed_version(body, response_headers)}
        end

      {:ok, status, headers, body} ->
        if status in upload_opts.exists_statuses do
          {:error, :already_exists}
        else
          HTTP.object_reply({:ok, status, headers, body}, upload_opts.condition)
        end

      other ->
        HTTP.object_reply(other, upload_opts.condition)
    end
  end

  defp complete_xml(etags) do
    [
      "<CompleteMultipartUpload>",
      for {number, etag} <- etags do
        [
          "<Part><PartNumber>",
          Integer.to_string(number),
          "</PartNumber><ETag>",
          etag,
          "</ETag></Part>"
        ]
      end,
      "</CompleteMultipartUpload>"
    ]
  end

  # The version a completing upload reports: the `<ETag>` of the XML body, or
  # the response's `etag` header when the body does not carry one.
  defp completed_version(body, headers) do
    parse_etag(body) || HTTP.version(HTTP.header(headers, "etag"))
  end

  # Best effort, under a short deadline of its own: the operation's may be spent.
  defp abort_upload(instance, opts, url, upload_id) do
    opts =
      opts
      |> Keyword.put(:deadline, System.monotonic_time(:millisecond) + 5_000)
      |> Keyword.put(:retries, 0)

    abort_url = url <> "?" <> URI.encode_query([{"uploadId", upload_id}], :rfc3986)
    _ = request(instance, opts, :small, :delete, abort_url, nil, [])
    :ok
  end

  # ── requests ──────────────────────────────────────────────────────────────

  defp request(instance, opts, kind, method, url, body, headers) do
    with {:ok, creds} <- Ankusa.Gateway.AWS.Credentials.get(opts) do
      # Signed per attempt: the signature carries the time it was made.
      HTTP.request(instance, opts, scope(opts), kind, fn ->
        {method, url, sign(opts, creds, method, url, body, headers), body}
      end)
    end
  end

  defp object_url(opts, key), do: endpoint(opts) <> "/" <> bucket(opts) <> "/" <> encode_path(key)

  defp scope(opts), do: {endpoint(opts), bucket(opts)}

  defp sign(opts, creds, method, url, body, extra_headers) do
    # The signature covers the host header, so it has to be derived from the same
    # URL handed to the signer — not from anything the HTTP client might do.
    # Temporary credentials add their session token as a signed header.
    headers =
      [{"host", authority(url)} | stringify(extra_headers)] ++
        if(creds.session_token, do: [{"x-amz-security-token", creds.session_token}], else: [])

    :aws_signature.sign_v4(
      creds.access_key_id,
      creds.secret_access_key,
      Keyword.fetch!(opts, :region),
      "s3",
      :calendar.universal_time(),
      method |> Atom.to_string() |> String.upcase(),
      url,
      headers,
      # A bodyless request signs the empty string — the hash S3 expects as
      # `x-amz-content-sha256` on a GET or DELETE. A body may be iodata: the
      # signer hashes it as is.
      body || "",
      # S3 signs the path exactly as sent; every other service wants it
      # URI-encoded a second time.
      uri_encode_path: false
    )
  end

  # ── URL building ──────────────────────────────────────────────────────────

  # Per-segment RFC 3986 percent-encoding: `/` stays a separator, everything
  # outside the unreserved set is escaped.
  defp encode_path(key) do
    unreserved = &URI.char_unreserved?/1

    key
    |> String.split("/")
    |> Enum.map_join("/", &URI.encode(&1, unreserved))
  end

  defp authority(url) do
    %URI{host: host, port: port, scheme: scheme} = URI.parse(url)
    default = if scheme == "https", do: 443, else: 80
    if port == default, do: host, else: "#{host}:#{port}"
  end

  defp stringify(headers) do
    Enum.map(headers, fn {k, v} -> {to_string(k), v} end)
  end

  defp bucket(opts), do: Keyword.fetch!(opts, :bucket)

  @doc false
  @spec endpoint(keyword()) :: String.t()
  def endpoint(opts) do
    Keyword.get(opts, :endpoint, "https://s3.#{Keyword.fetch!(opts, :region)}.amazonaws.com")
  end

  # ── ListObjectsV2 XML (stdlib :xmerl, no dependency needed for one xpath) ──

  # A 200 body is not guaranteed to be ListObjectsV2 XML — a proxy error page or
  # an emulator quirk will do it. `:xmerl_scan` *exits* on a malformed document;
  # that is an error for the listing, never a crash of the caller.
  #
  # The scanner is handed the raw bytes, not a charlist: it decodes the UTF-8 the
  # document declares, so codepoints above 127 read as illegal characters and a
  # listing containing one non-ASCII key would come back empty. Bytes that are not
  # valid UTF-8 in the first place exit the same way.
  defp parse_list_page(xml_body) do
    {doc, _rest} = :xmerl_scan.string(:binary.bin_to_list(xml_body), quiet: true)

    keys =
      ~c"//Contents/Key/text()"
      |> :xmerl_xpath.string(doc)
      |> Enum.map(fn {:xmlText, _parents, _pos, _lang, value, _type} -> List.to_string(value) end)

    truncated? = text(doc, ~c"//IsTruncated/text()") == "true"
    next = if truncated?, do: text(doc, ~c"//NextContinuationToken/text()")

    if truncated? and next == nil,
      do: {:error, :list_truncated_without_token},
      else: {:ok, keys, next}
  catch
    :exit, _not_xml -> {:error, :list_unreadable}
  end

  defp parse_upload_id(xml_body) do
    {doc, _rest} = :xmerl_scan.string(:binary.bin_to_list(xml_body), quiet: true)
    text(doc, ~c"//UploadId/text()")
  catch
    :exit, _not_xml -> nil
  end

  # One ListObjectsV2 page: `<Contents>` keys with their sizes, the
  # `<CommonPrefixes>` a delimiter rolled up, and the token the next page needs.
  defp parse_object_page(xml_body) do
    {doc, _rest} = :xmerl_scan.string(:binary.bin_to_list(xml_body), quiet: true)

    objects =
      for node <- :xmerl_xpath.string(~c"//Contents", doc) do
        %{key: text(node, ~c"Key/text()") || "", size: page_size(node)}
      end

    prefixes =
      ~c"//CommonPrefixes/Prefix/text()"
      |> :xmerl_xpath.string(doc)
      |> Enum.map(fn {:xmlText, _parents, _pos, _lang, value, _type} -> List.to_string(value) end)

    {:ok,
     %{objects: objects, prefixes: prefixes, next: text(doc, ~c"//NextContinuationToken/text()")}}
  catch
    :exit, _not_xml -> {:error, :list_unreadable}
  end

  defp page_size(node) do
    case text(node, ~c"Size/text()") do
      nil ->
        0

      value ->
        case Integer.parse(value) do
          {size, ""} -> size
          _not_an_integer -> 0
        end
    end
  end

  # The `<ETag>` a completing multipart upload reports, quotes stripped.
  defp parse_etag(xml_body) do
    {doc, _rest} = :xmerl_scan.string(:binary.bin_to_list(xml_body), quiet: true)
    HTTP.version(text(doc, ~c"//ETag/text()"))
  catch
    :exit, _not_xml -> nil
  end

  defp text(doc, path) do
    case :xmerl_xpath.string(path, doc) do
      [{:xmlText, _parents, _pos, _lang, value, _type} | _] -> List.to_string(value)
      _ -> nil
    end
  end
end
