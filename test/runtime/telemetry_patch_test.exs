defmodule Runtime.TelemetryPatchTest do
  # scripts/runtime/telemetry-patch and the emitter probe of scripts/runtime/telelem_rt_probe.erl,
  # offline and socket-free. The published sources come from the pinned Hex tarballs in
  # this checkout's Hex cache (.cache/hex, filled by scripts/setup), each checked against
  # scripts/runtime/hex-closure. The transformer runs as its own escript on synthetic
  # trees under tmp_dir; nothing here touches this checkout's deps/ or _build/.
  #
  # Not async: the probe test attaches a telemetry handler under [:bandit] and
  # [:thousand_island] for its duration, which a concurrent live Diagnostics check would see.
  use ExUnit.Case, async: false

  @moduletag :tmp_dir

  @root Path.expand("../..", __DIR__)
  @tool Path.join(@root, "scripts/runtime/telemetry-patch")
  @probe Path.join(@root, "scripts/runtime/telelem_rt_probe.erl")

  # Author pins (published base, patched result) and package metadata digests.
  @pkgs %{
    "bandit" => %{
      vsn: "1.14.1",
      module: Bandit.Telemetry,
      base: "029c40cb8f7af0846cf76f3d2db72aab5305af37a52166e6027de05f76efbc40",
      result: "2c72fd1836461626fb168be0ecda4727dccc772ea5b85f1f6228af0a34ce4399",
      meta: "e503829277a9c172a6d13a02ce42ec686b925094dba0fdb406b6d4e8e317d83f"
    },
    "thousand_island" => %{
      vsn: "1.6.0",
      module: ThousandIsland.Telemetry,
      base: "8e7736459dc13c902e95e9e7eb666245ef379c084a7eed6e2a28cd743ff5b483",
      result: "953f1d87e07def2ed91be3166f0b10ced875296d03ddaec73b39347491fd3653",
      meta: "d4a1085610259fd98f0588ba4ee21f0c4fe0c6ac50f3c146e516716bd8d57ef1"
    }
  }
  @apps ["bandit", "thousand_island"]

  defp sha(bin), do: :crypto.hash(:sha256, bin) |> Base.encode16(case: :lower)

  # {metadata.config, telemetry.ex} of the pinned tarball, read in memory.
  defp published(app) do
    %{vsn: vsn} = @pkgs[app]

    [outer] =
      for line <-
            File.read!(Path.join(@root, "scripts/runtime/hex-closure")) |> String.split("\n"),
          [^app, ^vsn, _inner, outer] <- [String.split(line, " ")],
          do: outer

    tar = File.read!(Path.join(@root, ".cache/hex/packages/hexpm/#{app}-#{vsn}.tar"))
    assert sha(tar) == outer
    {:ok, files} = :erl_tar.extract({:binary, tar}, [:memory])
    {_, contents} = List.keyfind(files, ~c"contents.tar.gz", 0)
    {_, meta} = List.keyfind(files, ~c"metadata.config", 0)
    {:ok, inner} = :erl_tar.extract({:binary, contents}, [:memory, :compressed])
    {_, src} = List.keyfind(inner, ~c"lib/#{app}/telemetry.ex", 0)
    {meta, src}
  end

  defp src_path(root, app), do: Path.join([root, "deps", app, "lib", app, "telemetry.ex"])

  # ROOT/deps/APP/{hex_metadata.config, lib/APP/telemetry.ex}, published bytes.
  defp tree(d) do
    root = Path.join(d, "root-#{System.unique_integer([:positive])}")

    for app <- @apps do
      {meta, src} = published(app)
      File.mkdir_p!(Path.dirname(src_path(root, app)))
      File.write!(Path.join([root, "deps", app, "hex_metadata.config"]), meta)
      File.write!(src_path(root, app), src)
    end

    root
  end

  defp tool(args) do
    {out, status} = System.cmd("escript", [@tool | args], stderr_to_stdout: true)
    {status, out}
  end

  defp digests(root), do: Enum.map(@apps, &(src_path(root, &1) |> File.read!() |> sha()))
  defp pins(key), do: Enum.map(@apps, &@pkgs[&1][key])
  # Not written: same inode, size, mtime and ctime (atime changes on every read).
  defp stamp(root) do
    for app <- @apps do
      s = File.stat!(src_path(root, app), time: :posix)
      {s.inode, s.size, s.mtime, s.ctime}
    end
  end

  test "the pinned tarballs give the author's base and metadata digests" do
    for app <- @apps do
      {meta, src} = published(app)
      assert sha(src) == @pkgs[app].base
      assert sha(meta) == @pkgs[app].meta
    end
  end

  test "fresh turns base/base into exactly the pinned result, only event/3 and @app_name",
       %{tmp_dir: d} do
    root = tree(d)
    assert {0, out} = tool(["fresh", root])
    assert digests(root) == pins(:result)
    assert out =~ "patched deps/bandit/lib/bandit/telemetry.ex"

    for app <- @apps do
      {_, base} = published(app)
      got = File.read!(src_path(root, app))
      refute got =~ ":telemetry.execute"
      refute got =~ "@app_name"

      assert got ==
               base
               |> String.replace("  @app_name :#{app}\n\n", "")
               |> String.replace(
                 "  defp event(suffix, measurements, metadata) do\n" <>
                   "    :telemetry.execute([@app_name | suffix], measurements, metadata)\n",
                 "  defp event(_suffix, _measurements, _metadata) do\n    :ok\n"
               )
    end

    assert {3, out} = tool(["fresh", root])
    assert out =~ "REFUSED {not_fresh_base,[result,result]}"
  end

  test "fresh refuses an existing _build and writes nothing", %{tmp_dir: d} do
    root = tree(d)
    File.mkdir_p!(Path.join(root, "_build"))
    assert {3, out} = tool(["fresh", root])
    assert out =~ "REFUSED build_dir_exists"
    assert digests(root) == pins(:base)
  end

  test "gate: an ordinary retry recognizes the exact result and writes nothing",
       %{tmp_dir: d} do
    root = tree(d)
    assert {0, _} = tool(["gate", root])
    before = stamp(root)
    assert {0, ""} = tool(["gate", root])
    assert stamp(root) == before
    assert digests(root) == pins(:result)
  end

  test "gate: base/result after an interruption completes the base one", %{tmp_dir: d} do
    root = tree(d)
    done = tree(d)
    assert {0, _} = tool(["fresh", done])
    File.cp!(src_path(done, "bandit"), src_path(root, "bandit"))
    assert {0, out} = tool(["gate", root])
    refute out =~ "deps/bandit"
    assert out =~ "patched deps/thousand_island"
    assert digests(root) == pins(:result)
  end

  test "gate validates both packages before writing either", %{tmp_dir: d} do
    cases = [
      {"one changed byte",
       fn r -> File.write!(src_path(r, "thousand_island"), "x", [:append]) end,
       "telemetry_ex_not_pinned_base_or_result"},
      {"other metadata",
       fn r ->
         File.write!(Path.join(r, "deps/thousand_island/hex_metadata.config"), "x", [:append])
       end, "package_identity_not_pinned"},
      {"symlinked file",
       fn r ->
         p = src_path(r, "thousand_island")
         File.rename!(p, p <> ".real")
         File.ln_s!(p <> ".real", p)
       end, "telemetry_ex_not_regular"},
      {"symlinked package dir",
       fn r ->
         p = Path.join(r, "deps/thousand_island")
         File.rename!(p, p <> ".real")
         File.ln_s!(p <> ".real", p)
       end, "not_a_real_directory"},
      {"one package absent", fn r -> File.rm_rf!(Path.join(r, "deps/thousand_island")) end,
       "one_package_absent"}
    ]

    for {name, break, code} <- cases do
      root = tree(d)
      break.(root)
      assert {3, out} = tool(["gate", root]), name
      assert out =~ "REFUSED {#{code}" or out =~ "REFUSED {{#{code}", "#{name}: #{out}"
      assert sha(File.read!(src_path(root, "bandit"))) == @pkgs["bandit"].base, name
    end
  end

  test "gate with both packages absent writes nothing and passes", %{tmp_dir: d} do
    root = Path.join(d, "empty")
    File.mkdir_p!(Path.join(root, "deps"))
    assert {0, ""} = tool(["gate", root])
  end

  # A stand-in for a stock build: Elixir.Bandit.Telemetry calling telemetry:execute/3.
  defp stock_beam do
    call =
      {:call, 1, {:remote, 1, {:atom, 1, :telemetry}, {:atom, 1, :execute}},
       [{nil, 1}, {:map, 1, []}, {:map, 1, []}]}

    forms = [
      {:attribute, 1, :module, :"Elixir.Bandit.Telemetry"},
      {:attribute, 1, :export, [event: 0]},
      {:function, 1, :event, 0, [{:clause, 1, [], [], [call]}]}
    ]

    {:ok, _, bin} = :compile.forms(forms, [:binary, :return_errors])
    bin
  end

  defp copy_loaded_ebin(app, dest) do
    File.mkdir_p!(dest)
    src = Path.join(to_string(:code.lib_dir(String.to_atom(app))), "ebin")
    for f <- File.ls!(src), do: File.cp!(Path.join(src, f), Path.join(dest, f))
    dest
  end

  test "gate refuses a stock, partial or unreadable build before writing; a patched build passes",
       %{tmp_dir: d} do
    for env <- ~w(dev test prod) do
      root = tree(d)
      ebin = Path.join(root, "_build/#{env}/lib/bandit/ebin")
      copy_loaded_ebin("bandit", ebin)
      File.write!(Path.join(ebin, "Elixir.Bandit.Telemetry.beam"), stock_beam())
      assert {3, out} = tool(["gate", root])

      assert out =~
               ~s(REFUSED {stale_build,"_build/#{env}/lib/bandit",{telemetry_imports_not_pinned)

      assert out =~ "rm -rf -- '_build/#{env}/lib/bandit'"
      assert digests(root) == pins(:base)
    end

    root = tree(d)

    ebin =
      copy_loaded_ebin("thousand_island", Path.join(root, "_build/test/lib/thousand_island/ebin"))

    File.rm!(Path.join(ebin, "Elixir.ThousandIsland.Telemetry.beam"))
    assert {3, out} = tool(["gate", root])
    assert out =~ "required_module_missing"
    assert digests(root) == pins(:base)

    root = tree(d)
    File.mkdir_p!(Path.join(root, "_build/test/lib"))
    File.ln_s!(Path.join(d, "elsewhere"), Path.join(root, "_build/test/lib/bandit"))
    assert {3, out} = tool(["gate", root])
    assert out =~ "not_a_real_directory"
    assert digests(root) == pins(:base)

    root = tree(d)
    for app <- @apps, do: copy_loaded_ebin(app, Path.join(root, "_build/test/lib/#{app}/ebin"))
    File.mkdir_p!(Path.join(root, "_build/prod/lib/bandit"))
    assert {0, _} = tool(["gate", root])
    assert digests(root) == pins(:result)
  end

  test "check-ebin: the loaded ebins pass; an extra emitter import refuses", %{tmp_dir: d} do
    [b, t] =
      for app <- @apps, do: Path.join(to_string(:code.lib_dir(String.to_atom(app))), "ebin")

    assert {0, out} = tool(["check-ebin", b, t])
    assert out =~ "ok check-ebin"

    copy = copy_loaded_ebin("bandit", Path.join(d, "bandit-ebin"))
    File.write!(Path.join(copy, "Elixir.Bandit.Telemetry.beam"), stock_beam())
    assert {3, out} = tool(["check-ebin", copy, t])
    assert out =~ "telemetry_imports_not_pinned"
  end

  test "this VM loaded the patched emitters from _build, built from the result sources" do
    for app <- @apps do
      mod = @pkgs[app].module

      beam = Path.join([to_string(:code.lib_dir(String.to_atom(app))), "ebin", "#{mod}.beam"])
      assert :code.which(mod) == to_charlist(beam)
      assert :beam_lib.md5(to_charlist(beam)) == {:ok, {mod, mod.module_info(:md5)}}
      assert {:ok, {^mod, [imports: imports]}} = :beam_lib.chunks(to_charlist(beam), [:imports])
      assert for({:telemetry, _, _} = i <- imports, do: i) == []
      assert mod.__info__(:compile)[:source] |> File.read!() |> sha() == @pkgs[app].result
    end
  end

  defp load_probe do
    {:ok, :telelem_rt_probe, bin} = :compile.file(to_charlist(@probe), [:binary, :return_errors])
    # Called through the module load_binary returns: not resolvable at compile time.
    {:module, probe} = :code.load_binary(:telelem_rt_probe, to_charlist(@probe), bin)
    assert probe == :telelem_rt_probe

    on_exit(fn ->
      :code.delete(:telelem_rt_probe)
      :code.purge(:telelem_rt_probe)
    end)

    probe
  end

  # A stock copy of the published emitter under another module name (same event names).
  defp stock_copy(app, name) do
    {_, src} = published(app)
    from = "defmodule #{inspect(@pkgs[app].module)} do"
    assert length(String.split(src, from)) == 2

    {_, _diagnostics} =
      Code.with_diagnostics(fn ->
        Code.compile_string(String.replace(src, from, "defmodule #{inspect(name)} do"))
      end)

    on_exit(fn ->
      :code.delete(name)
      :code.purge(name)
    end)

    name
  end

  test "probe: the patched emitters are silent, the control is delivered and the handler detached" do
    probe = load_probe()

    assert probe.emitter_probe(Bandit.Telemetry, ThousandIsland.Telemetry) ==
             ~c"EMITTERS_SILENT_CONTROL_DELIVERED_DETACHED"

    assert :telemetry.list_handlers([:bandit]) == []
    assert :telemetry.list_handlers([:thousand_island]) == []
    assert Telelem.Serve.Diagnostics.observe().telemetry_handlers == :none
  end

  test "probe positive control: stock copies of either emitter are reported and detached" do
    probe = load_probe()
    bandit = stock_copy("bandit", TelelemTest.StockBandit.Telemetry)
    island = stock_copy("thousand_island", TelelemTest.StockIsland.Telemetry)

    for {b, t} <- [
          {bandit, ThousandIsland.Telemetry},
          {Bandit.Telemetry, island},
          {bandit, island}
        ] do
      assert probe.emitter_probe(b, t) == ~c"EMITTER_EVENT_DELIVERED"
      assert :telemetry.list_handlers([:bandit]) == []
      assert :telemetry.list_handlers([:thousand_island]) == []
    end
  end
end
