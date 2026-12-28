defmodule Telelem.Sandbox.VerifiedTarget do
  @moduledoc """
  Contract §3 `VerifiedTarget`: one explicit fixture destination for a
  deployment ID, with its own fixture CA. Produced only by
  `Telelem.Sandbox.Bootstrap`; `check/2` re-validates on every resolve.

  Policy for this slice (fail closed, day-two review point):

    * `https` only; `host` is an IP literal on loopback (`127.0.0.0/8`, `::1`)
      in canonical form (`:inet.ntoa/1` of `address`, e.g. `"::1"`, never
      `"0:0:0:0:0:0:0:1"`). No hostnames, so a sandbox target never needs DNS,
      and the exact IP the verifier enrolls is the one the client dials.
    * `port` is an integer in `1..65535`.
    * `cacerts` is the fixture CA set: 1..8 distinct, canonically DER-encoded
      certificates, each with the CA basic constraint. `ca_sha256` is their
      lowercase-hex SHA-256 in the same order, for verifier enrollment. There
      is no fallback to the OS trust store: `tls_opts/1` passes `cacerts:`
      only.
    * `connections` says whether a connection to the target may carry more than
      one request: `:new`, the default of `build/5`, never; `:keep_http1`, as in
      `Telelem.Wire.Upstream`, "Kept connections". Only
      `Telelem.Sandbox.Bootstrap` asks for the second. A target made in any
      other way gets a new connection for every request.
    * `tls_opts/1` also fixes the OTP `ssl` connection option
      `log_level: :none`, so this client connection does not emit the
      handshake/alert reports that OTP `ssl` gates on that option (by default
      a rejected server certificate logs a `:notice` report). It does not
      change verification: the same certificates are accepted or rejected
      with the same error. It covers only reports that `ssl` gates on the
      connection's level, not every `ssl` log, other processes' logging or
      telemetry.

  `check/2` accepts only a `%VerifiedTarget{}` whose every field satisfies the
  above; anything else (wrong struct, extra or wrong-typed fields) is denied.

  **Remembered CA verdicts.** `check/2` runs many times per request. Whether a
  certificate is a canonical CA certificate depends on its bytes alone, so
  `build/5` remembers the certificates of each target it accepts, and `check/2`
  decodes only certificates it does not find there.

    * The key is the complete DER, compared byte for byte. Any other bytes, one
      changed bit included, are decoded and checked as before.
    * Only accepted certificates are remembered. `check/2` never adds one, so a
      request cannot.
    * The newest 128 are kept, enough for the largest `Bindings`. One that
      was dropped is decoded on every check again: slower, same answer.
    * Every other rule, `ca_sha256` included, is applied on every call.
    * It is not a trust decision and holds none. `ssl` gets the CA from
      the target on every connection and verifies the peer's chain, dates and
      name itself. Dates were never part of `check/2`: an expired CA is refused
      in the handshake, also when it expires while the VM runs.

  **Remembered targets.** The whole answer of `check/2` depends on its two
  arguments alone. So `Telelem.Sandbox.Bindings.remember/1`, called once by
  `Telelem.Sandbox.Bootstrap`, also remembers the targets it accepted, and
  `check/2` answers `:ok` at once for a target that is identical (`===`, every
  field) to the one remembered under the same ID. Any other value gets the full
  check. The next accepted `Bindings` replace them.

  **Decoded CAs.** `connect_opts/1` hands `ssl` the remembered certificates in
  decoded form, which `ssl` and Mint otherwise make from the same bytes at every
  connection. They are found by the complete DER too.
  """

  require Record

  Record.defrecordp(
    :otp_cert,
    :OTPCertificate,
    Record.extract(:OTPCertificate, from_lib: "public_key/include/public_key.hrl")
  )

  Record.defrecordp(
    :otp_tbs,
    :OTPTBSCertificate,
    Record.extract(:OTPTBSCertificate, from_lib: "public_key/include/public_key.hrl")
  )

  alias Telelem.Sandbox.Id

  @basic_constraints {2, 5, 29, 19}

  # `:persistent_term`: a list of accepted CA DERs, newest first. 16 targets of 8.
  @accepted {__MODULE__, :accepted_cas}
  @max_accepted 128
  # `:persistent_term`: those CAs decoded, DER => {`:otp` form, `:plain` form}.
  @decoded {__MODULE__, :decoded_cas}
  # `:persistent_term`: the targets of the last accepted `Bindings`, by ID.
  @targets {__MODULE__, :accepted_targets}

  @enforce_keys [:deployment_id, :scheme, :host, :address, :port, :cacerts, :ca_sha256]
  defstruct @enforce_keys ++ [connections: :new]
  @all_keys Enum.sort([:__struct__, :connections | @enforce_keys])

  @type t :: %__MODULE__{
          deployment_id: String.t(),
          scheme: :https,
          host: String.t(),
          address: :inet.ip_address(),
          port: 1..65535,
          cacerts: [binary()],
          ca_sha256: [String.t()],
          connections: :new | :keep_http1
        }

  @doc "Build from already-decoded parts; returns the same errors `check/2` would."
  @spec build(String.t(), String.t(), term(), [binary()], :new | :keep_http1) ::
          {:ok, t()} | {:error, atom()}
  def build(id, host, port, cacerts, connections \\ :new) do
    with {:ok, addr} <- loopback(host) do
      t = %__MODULE__{
        deployment_id: id,
        scheme: :https,
        host: host,
        address: addr,
        port: port,
        cacerts: cacerts,
        ca_sha256: Enum.map(List.wrap(cacerts), &sha256/1),
        connections: connections
      }

      with :ok <- check(t, id) do
        remember(cacerts)
        {:ok, t}
      end
    end
  end

  @doc """
  Re-validate a target bound under `id`. No I/O and no side effect; the answer
  depends only on the arguments.
  """
  @spec check(term(), String.t()) :: :ok | {:error, atom()}
  def check(%__MODULE__{} = t, id) do
    case :persistent_term.get(@targets, nil) do
      %{^id => known} when known === t -> :ok
      _ -> check_all(t, id)
    end
  end

  def check(_, _), do: {:error, :target_unverified}

  @doc false
  # For `Telelem.Sandbox.Bindings.remember/1`, at setup. Remembers all or none.
  def remember_targets(%{} = targets) do
    if Enum.all?(targets, fn {id, t} -> check(t, id) == :ok end),
      do: :persistent_term.put(@targets, targets),
      else: {:error, :target_unverified}
  end

  defp check_all(t, id) do
    cond do
      Enum.sort(Map.keys(t)) != @all_keys -> {:error, :target_unverified}
      not Id.valid?(id) or t.deployment_id != id -> {:error, :target_id_mismatch}
      t.scheme != :https -> {:error, :scheme_not_https}
      loopback(t.host) != {:ok, t.address} -> {:error, :non_loopback_host}
      not (is_integer(t.port) and t.port in 1..65535) -> {:error, :invalid_port}
      t.connections not in [:new, :keep_http1] -> {:error, :invalid_connections}
      not ca_set?(t.cacerts) -> {:error, :invalid_fixture_ca}
      t.ca_sha256 != Enum.map(t.cacerts, &sha256/1) -> {:error, :ca_digest_mismatch}
      true -> :ok
    end
  end

  @doc """
  TLS options for Mint/`:ssl`: fixture CA only, peer verification on,
  connection-level `ssl` logging off (`log_level: :none`).
  """
  @spec tls_opts(t()) :: keyword()
  def tls_opts(%__MODULE__{cacerts: cacerts}) do
    [
      cacerts: cacerts,
      verify: :verify_peer,
      versions: [:"tlsv1.3", :"tlsv1.2"],
      log_level: :none
    ]
  end

  @doc """
  `tls_opts/1` for `Mint.HTTP.connect/4`, with the same meaning and less work per
  connection: `cacerts` in decoded form.

  Mint adds a `:partial_chain` function that knows the CAs by their public keys, in
  the `:plain` form. Given `:otp` certificates it would never find one, and a pinned
  intermediate CA would be refused. So the function Mint makes from the DER goes with
  them. If any CA of the target is not remembered, this is `tls_opts/1`.
  """
  @spec connect_opts(t()) :: keyword()
  def connect_opts(%__MODULE__{cacerts: ders} = t) do
    known = :persistent_term.get(@decoded, %{})

    if Enum.all?(ders, &is_map_key(known, &1)) do
      plain = for der <- ders, do: known |> Map.fetch!(der) |> elem(1)

      t
      |> tls_opts()
      |> Keyword.merge(
        cacerts: for(der <- ders, do: {:cert, der, known |> Map.fetch!(der) |> elem(0)}),
        partial_chain: &Mint.Core.Transport.SSL.partial_chain(plain, &1)
      )
    else
      tls_opts(t)
    end
  end

  @doc false
  def loopback(host) when is_binary(host) and byte_size(host) in 1..45 do
    with true <- String.valid?(host),
         {:ok, a} <- :inet.parse_strict_address(String.to_charlist(host)) do
      cond do
        not loopback_addr?(a) -> {:error, :non_loopback_host}
        List.to_string(:inet.ntoa(a)) != host -> {:error, :non_canonical_host}
        true -> {:ok, a}
      end
    else
      _ -> {:error, :host_not_ip_literal}
    end
  end

  def loopback(_), do: {:error, :host_not_ip_literal}

  defp loopback_addr?({127, _, _, _}), do: true
  defp loopback_addr?({0, 0, 0, 0, 0, 0, 0, 1}), do: true
  defp loopback_addr?(_), do: false

  @doc false
  def ca_set?(ders) when is_list(ders) and length(ders) in 1..8,
    do: Enum.all?(ders, &accepted_ca?/1) and length(Enum.uniq(ders)) == length(ders)

  def ca_set?(_), do: false

  defp accepted_ca?(der), do: der in :persistent_term.get(@accepted, []) or ca_cert?(der)

  # Only for certificates that `check/2` has just accepted. Two concurrent builds
  # can lose an addition, which costs time later but changes no answer. A `put`
  # makes the VM scan every process, so there is none without a new certificate.
  defp remember(ders) do
    known = :persistent_term.get(@accepted, [])

    case ders -- known do
      [] ->
        :ok

      new ->
        all = Enum.take(new ++ known, @max_accepted)
        :persistent_term.put(@decoded, Map.new(all, &{&1, decode(&1)}))
        :persistent_term.put(@accepted, all)
    end
  end

  defp decode(der),
    do: {:public_key.pkix_decode_cert(der, :otp), :public_key.pkix_decode_cert(der, :plain)}

  @doc false
  def ca_cert?(der) when is_binary(der) do
    # Canonical DER only: no trailing bytes, no alternative encodings.
    true = :public_key.der_encode(:Certificate, :public_key.pkix_decode_cert(der, :plain)) == der
    otp_cert(tbsCertificate: tbs) = :public_key.pkix_decode_cert(der, :otp)
    exts = otp_tbs(tbs, :extensions)

    is_list(exts) and
      Enum.any?(exts, fn
        {:Extension, @basic_constraints, _crit, {:BasicConstraints, true, _}} -> true
        _ -> false
      end)
  rescue
    _ -> false
  end

  def ca_cert?(_), do: false

  defp sha256(der) when is_binary(der),
    do: Base.encode16(:crypto.hash(:sha256, der), case: :lower)

  defp sha256(_), do: ""
end
