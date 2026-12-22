defmodule Telelem.Ops.UI do
  @moduledoc """
  The single-field page over the route operations: `ui.html`, compiled in. The
  bytes are the same for every request and hold no route data, credential or
  configuration. `Telelem.Serve.HTTP` (its `ui:` option) owns the endpoint.

  The page's script calls `POST /v1/ops/{read,plan,apply}` (`ops_prefix/0`) on
  its own origin, one request per click, and nothing else. The only setting it
  offers is `preferred`. The key is typed in, stays in its input field and is
  read from there for each request; the script writes it nowhere else. A browser
  may still offer to save it, so use a throwaway profile.

  `headers/0` carries a content security policy that allows exactly the page's
  own inline script and style, by hash (computed here from the same bytes), and
  connections to the page's own origin. Everything else is refused: other
  scripts, styles, images, frames, forms, a base URL and being framed.
  """

  @ops_prefix "/v1/ops"

  @external_resource source = Path.join(__DIR__, "ui.html")
  @page File.read!(source)

  # Exactly one `<tag>...</tag>`, without attributes, or this does not compile.
  hash = fn tag ->
    [_before, text, _after] = String.split(@page, ["<#{tag}>", "</#{tag}>"])
    "'sha256-#{Base.encode64(:crypto.hash(:sha256, text))}'"
  end

  @policy "default-src 'none'; script-src #{hash.("script")}; style-src #{hash.("style")}; " <>
            "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

  @headers [
    {"content-type", "text/html; charset=utf-8"},
    {"cache-control", "no-store, no-transform"},
    {"connection", "close"},
    {"content-security-policy", @policy},
    {"referrer-policy", "no-referrer"},
    {"x-content-type-options", "nosniff"}
  ]

  @doc "The prefix of the operations that the page's script calls."
  @spec ops_prefix() :: String.t()
  def ops_prefix, do: @ops_prefix

  @doc "The page."
  @spec page() :: binary()
  def page, do: @page

  @doc "The exact header list the page is sent with."
  @spec headers() :: [{binary(), binary()}]
  def headers, do: @headers
end
