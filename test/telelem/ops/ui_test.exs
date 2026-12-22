defmodule Telelem.Ops.UITest do
  @moduledoc """
  `Telelem.Ops.UI`: the page's bytes and the policy it is sent with, read as text.

  The runner has no browser and no JavaScript engine, so **the script is not run
  here**: that the buttons work, that the policy lets the page work and what a
  person sees are for a browser run. Who gets the page is in `http_test.exs`.

      scripts/mix test test/telelem/ops/ui_test.exs --seed 0
  """
  use ExUnit.Case, async: true

  alias Telelem.Ops.UI

  test "the policy allows exactly the one served script and style, by hash" do
    policy =
      "default-src 'none'; script-src '#{hash("script")}'; style-src '#{hash("style")}'; " <>
        "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

    assert UI.headers() == [
             {"content-type", "text/html; charset=utf-8"},
             {"cache-control", "no-store, no-transform"},
             {"connection", "close"},
             {"content-security-policy", policy},
             {"referrer-policy", "no-referrer"},
             {"x-content-type-options", "nosniff"}
           ]

    # A browser turns CR into LF before it hashes, so there is none.
    refute UI.page() =~ "\r"
    assert UI.page() |> String.to_charlist() |> List.ascii_printable?()
  end

  test "the page names no other asset, address, frame, form or inline handler" do
    markup = markup()

    refute markup =~ ~r/\b(src|href|style|on\w+)\s*=/i
    refute markup =~ ~r/<(link|img|iframe|frame|object|embed|base|form|a|svg|template)\b/i

    # In the style and the script too.
    for text <- ["//www", "http:", "https:", "url(", "@import", "data:"],
        do: refute(UI.page() =~ text, text)
  end

  test "one setting can be edited; the key field is empty, masked and never submitted by name" do
    markup = markup()

    assert Regex.scan(~r/<(?:input|select|textarea|button)\b[^>]*>/, markup) == [
             [~s(<input id="route" type="text" autocomplete="off" spellcheck="false">)],
             [~s(<input id="key" type="password" autocomplete="off">)],
             [~s(<button id="open" type="button">)],
             [~s(<select id="preferred" autocomplete="off">)],
             [~s(<button id="plan" type="button">)],
             [~s(<button id="apply" type="button">)]
           ]

    refute markup =~ "contenteditable"
  end

  test "the script names the three operations once each, no other path, in one request call" do
    script = element("script")
    paths = for [_, path] <- Regex.scan(~r{["'`](/[^"'`]*)["'`]}, script), do: path
    assert UI.ops_prefix() == "/v1/ops"
    assert Enum.sort(paths) == ["/v1/ops/apply", "/v1/ops/plan", "/v1/ops/read"]
    assert length(String.split(script, "fetch(")) == 2
    assert script =~ ~s(credentials: "omit")
    assert script =~ ~s(redirect: "error")
  end

  test "the script has no storage, cookie, HTML insertion, timer, navigation or other channel" do
    script = element("script")

    for word <- ~w(localStorage sessionStorage indexedDB caches cookie serviceWorker
                   innerHTML outerHTML insertAdjacentHTML setHTML document.write DOMParser
                   createContextualFragment createElement setAttribute eval Function import
                   setTimeout setInterval requestAnimationFrame location history window
                   XMLHttpRequest WebSocket EventSource sendBeacon postMessage Worker
                   BroadcastChannel clipboard console alert prompt),
        do: refute(script =~ word, word)

    # The key is read in two places: the check of its form, and the request's header.
    assert length(String.split(script, ~s|at("key")|)) == 3
    assert script =~ ~s|KEY.test(at("key").value)|
    assert script =~ ~s|"authorization": "Bearer " + at("key").value|
  end

  # The text of the page's only element `tag`, taken apart independently of the module.
  defp element(tag) do
    assert [[_, text]] = Regex.scan(~r/<#{tag}\b[^>]*>(.*?)<\/#{tag}>/s, UI.page())
    assert length(Regex.scan(~r/<#{tag}\b/, UI.page())) == 1
    text
  end

  defp hash(tag), do: "sha256-" <> Base.encode64(:crypto.hash(:sha256, element(tag)))

  # The page without the script's and the style's text.
  defp markup do
    for tag <- ["script", "style"], reduce: UI.page() do
      page -> String.replace(page, element(tag), "")
    end
  end
end
