# Route-store provisioning entrypoint (M2a, TEL-015 "`up` twice preserves state").
#
# Runs INSIDE the writer environment that scripts/route-store/launch builds: the
# runner container, after scripts/with-route-store-lock has taken the store lock and
# exec'd `elixir` into this script. Do not run it any other way; it refuses to touch
# the store unless it can see that this OS process holds that lock.
#
#   elixir -pa EBIN main.exs provision --dir D --tenant T --route R --deployments A,B \
#       --preferred A --fallback-on-refusal true|false --deadline-ms N --max-attempts 1|2 \
#       [--retry-failures true|false]
#
# --retry-failures is false if not given. With true, a request that fails before any output
# reaches the client goes to the other deployment too, once, after most failures and not only
# a refusal. The first one may have written and billed part of an answer by then. So the
# request CAN BE CARRIED OUT AND PAID FOR TWICE. It needs --fallback-on-refusal true and --max-attempts 2,
# and it cannot be changed later (docs/m2a-contracts.md, "Retry after other failures").
#
# It creates revision 1 of one route in an empty store, and nothing else: it never
# opens, changes or replaces a provisioned one. The compiled artifact's foreground entry
# (foreground.ex, `boot-artifact`) opens the store.
#
# stdout carries exactly one compact JSON object per line (events below); stderr
# carries "route-store: ..." diagnostics. Exit status:
#   0  provisioned
#   2  usage, or the store directory fails the trusted-directory contract
#   3  the store refused (reason in the "error" event, e.g. already_provisioned)
#   4  this OS process does not hold the store lock; nothing was touched
#   1  anything else (unexpected)

defmodule RouteStore.Main do
  alias Telelem.Ops.FileStore
  alias Telelem.Route.Revision
  alias Telelem.Sandbox.PathPolicy

  # Trusted-directory contract (m2a-contracts §3, Telelem.Sandbox.Bootstrap): the
  # launcher-owned sandbox root is immutable to the writer (read-only rootfs); the
  # store is a separate writable mount strictly below it.
  @sandbox_root "/sbx"

  def main(["provision" | rest]), do: provision(rest)
  def main(_), do: usage("expected provision")

  ## provision

  @provision_opts [
    dir: :string,
    tenant: :string,
    route: :string,
    deployments: :string,
    preferred: :string,
    fallback_on_refusal: :string,
    deadline_ms: :integer,
    max_attempts: :integer
  ]
  @provision_optional [retry_failures: :string]

  defp provision(argv) do
    opts = parse(argv, @provision_opts, @provision_optional)
    dir = opts[:dir]
    trusted_dir!(dir)
    lock_held!(dir)

    fallback = boolean(opts, :fallback_on_refusal)
    retry = boolean(Keyword.put_new(opts, :retry_failures, "false"), :retry_failures)

    attrs = %{
      route_id: opts[:route],
      rev: 1,
      deployments: String.split(opts[:deployments], ","),
      preferred: opts[:preferred],
      fallback_on_refusal: fallback,
      deadline_ms: opts[:deadline_ms],
      max_attempts: opts[:max_attempts],
      retry_failures: retry
    }

    with {:ok, revision} <- Revision.new(attrs) |> tag(:invalid_revision),
         :ok <- FileStore.provision(dir, opts[:tenant], revision) do
      emit(%{event: "provisioned", tenant_id: opts[:tenant], record: record_json(revision)})
      halt(0)
    else
      {:error, reason} -> refused("provision", reason)
    end
  end

  ## checks

  # The store path must follow the launcher's trusted-directory contract before any
  # FileStore call. FileStore re-checks the path itself (PathPolicy.safe_root).
  defp trusted_dir!(dir) do
    checks = [
      {PathPolicy.normalized_absolute?(dir), :path},
      {dir != @sandbox_root and PathPolicy.under?(dir, @sandbox_root), :outside_sandbox_root},
      {not PathPolicy.denied?(dir, PathPolicy.default_denied_roots()), :denied_root},
      {PathPolicy.safe_root(@sandbox_root) == :ok, :sandbox_root_unsafe},
      {match?({:ok, _}, PathPolicy.walk_below(@sandbox_root, dir, :directory)), :store_dir_unsafe}
    ]

    case Enum.find(checks, fn {ok, _} -> not ok end) do
      nil ->
        :ok

      {_, why} ->
        fail(2, "store directory #{inspect(dir)} fails the trusted-directory contract: #{why}")
    end
  end

  # The lock wrapper exec'd into this OS process with the locked descriptor. Verify,
  # from the kernel's view, that this process still has that descriptor, that it is
  # the store directory's inode and that an exclusive flock is attached to it
  # (RouteStore.StoreLock, store_lock.ex, shared with the compiled foreground entry).
  defp lock_held!(dir) do
    case RouteStore.StoreLock.held(dir) do
      {:ok, _lock} ->
        :ok

      :error ->
        fail(
          4,
          "this process does not hold the store lock on #{inspect(dir)}; run it through scripts/route-store"
        )
    end
  end

  ## helpers

  defp parse(argv, spec, optional) do
    case OptionParser.parse(argv, strict: spec ++ optional) do
      {opts, [], []} ->
        missing = Enum.reject(Keyword.keys(spec), &Keyword.has_key?(opts, &1))
        if missing != [], do: usage("missing #{Enum.map_join(missing, ", ", &flag/1)}")
        opts

      {_, rest, bad} ->
        usage("unexpected arguments #{inspect(rest ++ Enum.map(bad, &elem(&1, 0)))}")
    end
  end

  defp boolean(opts, key) do
    case opts[key] do
      "true" -> true
      "false" -> false
      _ -> usage("#{flag(key)} must be true or false")
    end
  end

  defp flag(key), do: "--" <> String.replace(Atom.to_string(key), "_", "-")

  # A new record has had no plan applied to it.
  defp record_json(%Revision{} = r) do
    %{
      route_id: r.route_id,
      rev: r.rev,
      deployments: r.deployments,
      preferred: r.preferred,
      fallback_on_refusal: r.fallback_on_refusal,
      deadline_ms: r.deadline_ms,
      max_attempts: r.max_attempts,
      retry_failures: r.retry_failures,
      digest: r.digest,
      last_plan_digest: nil
    }
  end

  defp tag({:ok, _} = ok, _), do: ok
  defp tag({:error, reason}, what), do: {:error, {what, reason}}

  defp refused(op, reason) do
    emit(%{event: "error", op: op, reason: reason_text(reason)})
    IO.puts(:stderr, "route-store: #{op} refused: #{inspect(reason)}")
    halt(3)
  end

  defp reason_text(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp reason_text(reason), do: inspect(reason)

  defp usage(msg), do: fail(2, "usage: #{msg}")

  defp fail(code, msg) do
    IO.puts(:stderr, "route-store: " <> msg)
    halt(code)
  end

  defp emit(map), do: IO.puts(JSON.encode!(map))

  defp halt(code), do: System.halt(code)
end

RouteStore.Main.main(System.argv())
