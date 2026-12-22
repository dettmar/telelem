defmodule Telelem.MixProject do
  use Mix.Project

  # Toolchain is pinned by the runner image (scripts/Dockerfile):
  # Elixir 1.20.5 / OTP 28.5.0.8. See docs/runner.md.
  def project do
    [
      app: :telelem,
      version: "0.1.0",
      elixir: "~> 1.20",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [extra_applications: [:logger, :crypto, :public_key, :ssl]]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  # Exact pins; transitive versions and checksums live in mix.lock.
  # Cooldown (same policy as fixtures/wire): only Hex releases published
  # before 2026-11-17T00:00:00Z, except security fixes. Plug is pinned directly
  # to 1.21.0 (2026-12-22), which fixes EEF-CVE-2026-155471 in 1.20.4. Mint 1.12.0
  # (2026-12-12) and the locked hpax 1.1.1 (2026-12-11) are the first releases that
  # fix the advisories listed in docs/runner.md.
  defp deps do
    [
      {:mint, "== 1.12.0"},
      {:bandit, "== 1.14.1"},
      {:plug, "== 1.21.0"},
      {:stream_data, "== 1.4.0", only: [:dev, :test]}
    ]
  end
end
