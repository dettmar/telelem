defmodule Telelem.Serve.Bearer do
  @moduledoc """
  Sandbox bearer authentication callback for `Telelem.Serve.Ingress`.

      new(entries) -> {:ok, authenticate} | {:error, :invalid_config}
      new(entries, min_token_chars) -> the same

  `authenticate` is a 1-arity function suitable as Ingress's
  `:authenticate` option. It returns `{:ok, %Telelem.Sandbox.Principal{}}`
  for a configured token and `{:error, :unauthenticated}` for anything
  else. It opens no socket, reads no file, logs nothing and keeps no state.

  ## Entries (trusted configuration)

  A proper list of 1 to 16 entries, each a 4-tuple

      {sha256_digest, tenant_id, subject_id, permissions}

    * `sha256_digest` — the raw 32-byte SHA-256 of the token (not hex);
    * `tenant_id`, `subject_id` — `Telelem.Sandbox.Id` values;
    * `permissions` — a proper list of at most four distinct
      `Telelem.Sandbox.Principal.permissions/0` atoms.

  Each entry becomes one `:sandbox` principal built with
  `Telelem.Sandbox.Principal.new/4`. Two entries with the same digest, more
  than 16 entries, an improper list or any other shape is
  `{:error, :invalid_config}`; no reason or entry data is returned. The list
  walks stop after the 16th entry and the fourth permission, so an
  oversized or improper list is never traversed in full. Retained binaries
  are copied, so the callback holds no reference to a larger binary the
  entries were sliced from. The digests live in the callback's closure
  environment.

  ## Request (`auth_input`)

  In this order, the first failure is `{:error, :unauthenticated}`:

   1. `auth_input` is a binary of at most 1024 bytes (checked before any
      parsing).
   2. It is exactly `Bearer`, compared ASCII case-insensitively, then one or
      more ASCII spaces (0x20), then a token68 (RFC 9110 §11.2:
      `1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"="`) and
      nothing else: no leading, trailing or other whitespace, no second
      token, no parameters.
   3. The token, as received, is hashed once with SHA-256, and the digest
      is compared with every configured digest using `:crypto.hash_equals/2`.
      All comparisons run; a match does not end the walk.
   4. No match is `{:error, :unauthenticated}`, the same value as a
      malformed input.

  `new/2` also refuses, with the same `{:error, :unauthenticated}`, a token of
  fewer than `min_token_chars` characters before its `=` padding, even if its
  digest is configured. That is a bound on length, not on entropy.

  ## Limits

    * Each digest comparison is constant time. The callback as a whole is
      not: the size check, scheme and grammar parsing, hashing and
      selection of the matched entry all take time that depends on the input.
    * This module only verifies. Issuing real credentials, delivering them,
      and ensuring they carry enough entropy for an unsalted SHA-256 to be
      an adequate verifier are separate, unaddressed work; a low-entropy
      token is guessable offline from its digest. Use synthetic fixture
      tokens only.
  """

  alias Telelem.Sandbox.{Id, Principal}

  @max_entries 16
  @max_permissions 4
  @max_input_bytes 1024
  @digest_bytes 32

  @type permission :: Principal.permission()
  @type entry :: {<<_::256>>, String.t(), String.t(), [permission()]}
  @type authenticate :: (term() -> {:ok, Principal.t()} | {:error, :unauthenticated})

  @doc "Largest accepted `auth_input`, in bytes."
  def max_input_bytes, do: @max_input_bytes

  @doc "Largest accepted number of entries."
  def max_entries, do: @max_entries

  @doc "Builds the authentication callback. See the moduledoc."
  @spec new(term()) :: {:ok, authenticate()} | {:error, :invalid_config}
  def new(entries) do
    case walk(entries, 0, []) do
      {:ok, table} -> {:ok, fn auth_input -> authenticate(table, auth_input) end}
      :error -> {:error, :invalid_config}
    end
  end

  @doc """
  `new/1` with a minimum token length, in characters before any `=` padding
  (1 to `max_input_bytes/0`). See the moduledoc.
  """
  @spec new(term(), term()) :: {:ok, authenticate()} | {:error, :invalid_config}
  def new(entries, min_token_chars)
      when is_integer(min_token_chars) and min_token_chars >= 1 and
             min_token_chars <= @max_input_bytes do
    with {:ok, authenticate} <- new(entries) do
      {:ok,
       fn auth_input ->
         if long_enough?(auth_input, min_token_chars),
           do: authenticate.(auth_input),
           else: unauthenticated()
       end}
    end
  end

  def new(_entries, _min_token_chars), do: {:error, :invalid_config}

  ## Configuration

  # Bounded walk: stops at the first non-cons tail or after @max_entries.
  defp walk([], n, acc) when n > 0, do: {:ok, Enum.reverse(acc)}

  defp walk([entry | rest], n, acc) when n < @max_entries do
    with {:ok, {digest, _} = row} <- entry(entry),
         false <- List.keymember?(acc, digest, 0) do
      walk(rest, n + 1, [row | acc])
    else
      _ -> :error
    end
  end

  defp walk(_, _, _), do: :error

  defp entry({digest, tenant_id, subject_id, permissions})
       when is_binary(digest) and byte_size(digest) == @digest_bytes do
    with true <- Id.valid?(tenant_id) and Id.valid?(subject_id),
         {:ok, perms} <- permissions(permissions, 0, []),
         {:ok, %Principal{} = p} <-
           Principal.new(:binary.copy(tenant_id), :binary.copy(subject_id), :sandbox, perms) do
      {:ok, {:binary.copy(digest), p}}
    else
      _ -> :error
    end
  end

  defp entry(_), do: :error

  defp permissions([], _n, acc), do: {:ok, acc}

  defp permissions([perm | rest], n, acc) when n < @max_permissions and is_atom(perm) do
    if perm in Principal.permissions() and perm not in acc,
      do: permissions(rest, n + 1, [perm | acc]),
      else: :error
  end

  defp permissions(_, _, _), do: :error

  ## Request

  defp authenticate(table, input)
       when is_binary(input) and byte_size(input) <= @max_input_bytes do
    with {:ok, token} <- token(input) do
      digest = :crypto.hash(:sha256, token)

      case Enum.reduce(table, nil, &match(digest, &1, &2)) do
        %Principal{} = p -> {:ok, p}
        nil -> unauthenticated()
      end
    end
  end

  defp authenticate(_table, _input), do: unauthenticated()

  # The same size bound and grammar as authenticate/2, which then parses again.
  defp long_enough?(input, min) when is_binary(input) and byte_size(input) <= @max_input_bytes do
    case token(input) do
      {:ok, token} -> byte_size(String.trim_trailing(token, "=")) >= min
      _ -> false
    end
  end

  defp long_enough?(_input, _min), do: false

  # Every configured digest is compared; the accumulator keeps the (unique)
  # match without ending the walk.
  defp match(digest, {configured, principal}, acc) do
    if :crypto.hash_equals(digest, configured) and acc == nil, do: principal, else: acc
  end

  defp token(<<b, e, a, r, e2, r2, ?\s, rest::binary>>)
       when b in ~c"Bb" and e in ~c"Ee" and a in ~c"Aa" and r in ~c"Rr" and e2 in ~c"Ee" and
              r2 in ~c"Rr" do
    rest |> skip_spaces() |> token68()
  end

  defp token(_), do: unauthenticated()

  defp skip_spaces(<<?\s, rest::binary>>), do: skip_spaces(rest)
  defp skip_spaces(rest), do: rest

  defguardp tchar?(c)
            when c in ?a..?z or c in ?A..?Z or c in ?0..?9 or c in ~c"-._~+/"

  defp token68(<<c, rest::binary>> = token) when tchar?(c) do
    if token68_rest(rest), do: {:ok, token}, else: unauthenticated()
  end

  defp token68(_), do: unauthenticated()

  defp token68_rest(<<c, rest::binary>>) when tchar?(c), do: token68_rest(rest)
  defp token68_rest(padding), do: padding?(padding)

  defp padding?(<<>>), do: true
  defp padding?(<<?=, rest::binary>>), do: padding?(rest)
  defp padding?(_), do: false

  defp unauthenticated, do: {:error, :unauthenticated}
end
