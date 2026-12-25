%% Build-time assembler and static checker for the listener-free compiled runtime
%% artifact (scripts/runtime/README.md). Runs only inside the approved runner image,
%% with --network none, from scripts/runtime/build.sh and scripts/runtime/verify.
%% It is build/verification tooling: it is never copied into the artifact.
%%
%%   erl -noshell -boot start_clean -pa EBIN -pa HEX_EBIN -run telelem_rt_build unpack \
%%       HEX_CLOSURE TARDIR DEPS
%%   erl -noshell -boot start_clean -pa EBIN -run telelem_rt_build probe_boot RT OUTDIR
%%   erl -noshell -boot start_clean -pa EBIN -run telelem_rt_build assemble \
%%       BUILD_LIB RUNTIME_LIB OUT APP_CLOSURE SYS_CONFIG
%%   erl -noshell -boot start_clean -pa EBIN -run telelem_rt_build check \
%%       RT APP_CLOSURE SYS_CONFIG
%%
%% assemble: resolves the actual application closure of `telelem_runtime` (the boot
%% hook app, RUNTIME_LIB/telelem_runtime; it depends on telelem) from the .app files
%% (BUILD_LIB = the fresh _build/prod/lib, then the image's Elixir and OTP lib dirs),
%% refuses unless it equals APP_CLOSURE exactly, copies ebin/ and priv/ of each app to
%% OUT/lib/APP-VSN (each protocol as Mix consolidated it), writes
%% OUT/releases/0.1.0/telelem.rel, makes telelem.script and telelem.boot with systools
%% (no_dot_erlang, warnings as errors, every path under $TELELEM) and copies SYS_CONFIG
%% byte for byte.
%%
%% check: reads only the files under RT and re-derives every claim from them (lib and
%% releases listings, each .app, the .rel, script/boot agreement, boot instructions,
%% sys.config bytes and term, consolidated protocols, no source or script files, no
%% symlinks).
%%
%% Output: one fixed "rt-build: ..." line per step on stdout. Exit 0 ok, 3 refused.
-module(telelem_rt_build).
-export([unpack/1, assemble/1, check/1, probe_boot/1]).

-include_lib("kernel/include/file.hrl").

-define(REL_NAME, "telelem").
-define(REL_VSN, "0.1.0").
-define(BOOT_VAR, "TELELEM").
-define(ELIXIR_LIB, "/usr/local/lib/elixir/lib").
-define(SYS_CONFIG,
        [{kernel, [{logger_level, none}, {error_logger, silent}]},
         {logger, [{level, none}, {default_handler, false}]}]).
%% Reviewed bytes of scripts/runtime/sys.config (Sol two-VM control treatment).
-define(SYS_CONFIG_SHA256,
        "b622309ee3ca46831ec83775a67dd2c4f5ccbc01960567ee82c219f04f3b8dc3").
%% scripts/runtime/telelem_runtime.app, the boot hook (telelem_runtime_app.erl).
-define(HOOK_APP,
        {application, telelem_runtime,
         [{description, "telelem listener-free runtime boot hook"},
          {vsn, "0.1.0"},
          {modules, [telelem_runtime_app]},
          {registered, []},
          {applications, [kernel, stdlib, ssl, telelem]},
          {mod, {telelem_runtime_app, []}}]}).
-define(RELEASE_FILES, ["sys.config", "telelem.boot", "telelem.rel", "telelem.script"]).
%% File name suffixes that would carry source, configuration code or scripts.
-define(DENIED_SUFFIXES, [".ex", ".exs", ".erl", ".hrl", ".eex", ".sh", ".escript", ".erlang"]).

%% ------------------------------------------------------------------------------------
%% unpack (replaces `mix deps.get`, which needs Hex's registry cache even offline)

%% For each HEX_CLOSURE line: TARDIR/NAME-VSN.tar must have OUTER_SHA256; Hex's own
%% unpacker (mix_hex_tarball, which also checks the tarball's internal CHECKSUM)
%% must report exactly INNER_SHA256 and OUTER_SHA256; it unpacks into DEPS/NAME.
%% DEPS must not exist. TARDIR must hold exactly these tarballs.
unpack([HexClosure, TarDir, Deps]) ->
    run(fun() -> do_unpack(HexClosure, TarDir, Deps) end);
unpack(_) ->
    usage().

do_unpack(HexClosure, TarDir, Deps) ->
    Pkgs = read_hex_closure(HexClosure),
    expect(not filelib:is_file(Deps), deps_exist),
    expect(ls(TarDir) =:= lists:sort([N ++ "-" ++ V ++ ".tar" || {N, V, _, _} <- Pkgs]),
           tarball_set),
    lists:foreach(
      fun({N, V, Inner, Outer}) ->
              Tar = filename:join(TarDir, N ++ "-" ++ V ++ ".tar"),
              {ok, Bin} = file:read_file(Tar),
              expect(sha256(Bin) =:= Outer, {tarball_digest, N}),
              Dest = filename:join(Deps, N),
              case mix_hex_tarball:unpack(Bin, Dest) of
                  {ok, #{inner_checksum := I, outer_checksum := O, metadata := Meta}} ->
                      expect(hex(I) =:= Inner, {inner_checksum, N}),
                      expect(hex(O) =:= Outer, {outer_checksum, N}),
                      expect(maps:get(<<"name">>, Meta, none) =:= list_to_binary(N), {meta_name, N}),
                      expect(maps:get(<<"version">>, Meta, none) =:= list_to_binary(V),
                             {meta_version, N});
                  Other ->
                      fail({unpack, N, Other})
              end,
              io:format("rt-build: unpacked ~s ~s inner ~s outer ~s~n", [N, V, Inner, Outer])
      end, Pkgs),
    expect(ls(Deps) =:= lists:sort([N || {N, _, _, _} <- Pkgs]), deps_set),
    ok("unpacked " ++ integer_to_list(length(Pkgs)) ++ " Hex packages; checksums match").

read_hex_closure(File) ->
    {ok, Bin} = file:read_file(File),
    Lines = [string:split(L, " ", all)
             || L <- string:split(binary_to_list(Bin), "\n", all), L =/= "", hd(L) =/= $#],
    Pkgs = [{N, V, I, O} || [N, V, I, O] <- Lines, length(I) =:= 64, length(O) =:= 64],
    expect(Pkgs =/= [] andalso length(Pkgs) =:= length(Lines), hex_closure_invalid),
    Pkgs.

%% ------------------------------------------------------------------------------------
%% assemble

assemble([BuildLib, RtLib, Out, ClosureFile, SysConfig]) ->
    run(fun() -> do_assemble({BuildLib, RtLib}, Out, ClosureFile, SysConfig) end);
assemble(_) ->
    usage().

do_assemble(BuildLib, Out, ClosureFile, SysConfig) ->
    {Erts, Want, WantAbsent} = read_closure(ClosureFile),
    expect(erlang:system_info(version) =:= Erts, erts_version_mismatch),
    expect(not filelib:is_file(Out), out_exists),
    {Apps, Absent} = resolve(BuildLib),
    Got = [{A, V, S} || {A, V, S, _Dir} <- Apps],
    report_closure(Got, Absent),
    expect(Got =:= Want, app_closure_mismatch),
    expect(Absent =:= WantAbsent, optional_absent_mismatch),
    ok("app closure matches app-closure (" ++ integer_to_list(length(Got)) ++ " apps)"),
    LibOut = filename:join(Out, "lib"),
    Consolidated = filename:join([element(1, BuildLib), "telelem", "consolidated"]),
    [copy_app(A, Dir, filename:join(LibOut, atom_to_list(A) ++ "-" ++ V), Consolidated)
     || {A, V, _S, Dir} <- Apps],
    ok("copied APP.app, the declared .beam files (protocols consolidated) and priv/ of each app"),
    RelDir = filename:join([Out, "releases", ?REL_VSN]),
    ok = filelib:ensure_path(RelDir),
    RelBase = filename:join(RelDir, ?REL_NAME),
    Rel = rel_term(Erts, Got),
    ok = file:write_file(RelBase ++ ".rel", io_lib:format("~tp.~n", [Rel])),
    Paths = [filename:join([LibOut, atom_to_list(A) ++ "-" ++ V, "ebin"]) || {A, V, _} <- Got],
    Res = systools:make_script(RelBase,
                               [{path, Paths}, {outdir, RelDir},
                                {variables, [{?BOOT_VAR, Out}]},
                                no_dot_erlang, no_warn_sasl, warnings_as_errors, silent]),
    %% silent mode: ok | {ok, Mod, Warnings}; only an empty warning list is accepted.
    expect(Res =:= ok orelse Res =:= {ok, systools_make, []}, {make_script, Res}),
    ok("systools:make_script wrote telelem.script and telelem.boot"),
    {ok, Bytes} = file:read_file(SysConfig),
    expect(sha256(Bytes) =:= ?SYS_CONFIG_SHA256, sys_config_digest_mismatch),
    ok = file:write_file(filename:join(RelDir, "sys.config"), Bytes),
    ok("sys.config copied (sha256 " ++ ?SYS_CONFIG_SHA256 ++ ")"),
    do_check(Out, ClosureFile).

%% Breadth-first closure of telelem_runtime over applications ++ included_applications.
%% An app listed in optional_applications that no root provides is recorded as absent.
resolve(BuildLib) ->
    resolve([telelem_runtime], BuildLib, #{}, []).

resolve([], _BuildLib, Found, Absent) ->
    Apps = lists:sort(fun cmp_app/2, maps:values(Found)),
    {Apps, lists:usort(Absent)};
resolve([A | Rest], BuildLib, Found, Absent) when is_map_key(A, Found) ->
    resolve(Rest, BuildLib, Found, Absent);
resolve([A | Rest], BuildLib, Found, Absent) ->
    {V, S, Dir, Props} = locate(A, BuildLib),
    Deps = proplists:get_value(applications, Props, []) ++
           proplists:get_value(included_applications, Props, []),
    Optional = proplists:get_value(optional_applications, Props, []),
    {Next, Abs} =
        lists:foldl(fun(D, {N, Ab}) ->
                            case lists:member(D, Optional) andalso candidates(D, BuildLib) =:= [] of
                                true -> {N, [D | Ab]};
                                false -> {N ++ [D], Ab}
                            end
                    end, {[], []}, Deps),
    resolve(Rest ++ Next, BuildLib, Found#{A => {A, V, S, Dir}}, Abs ++ Absent).

%% kernel, stdlib first (boot order needs them), then by name.
cmp_app({kernel, _, _, _}, _) -> true;
cmp_app(_, {kernel, _, _, _}) -> false;
cmp_app({stdlib, _, _, _}, _) -> true;
cmp_app(_, {stdlib, _, _, _}) -> false;
cmp_app({A, _, _, _}, {B, _, _, _}) -> A =< B.

%% Exactly one root must provide the app: the boot hook app (runtime), the fresh build
%% (project or hex), the image's Elixir lib dir, or the image's OTP lib dir.
locate(A, BuildLib) ->
    case candidates(A, BuildLib) of
        [{S, Dir}] ->
            Props = app_props(filename:join([Dir, "ebin", atom_to_list(A) ++ ".app"]), A),
            {proplists:get_value(vsn, Props), S, Dir, Props};
        [] ->
            fail({app_missing, A});
        _ ->
            fail({app_ambiguous, A})
    end.

candidates(A, {BuildLib, RtLib}) ->
    N = atom_to_list(A),
    Build = filename:join(BuildLib, N),
    Rt = filename:join(RtLib, N),
    BuildSrc = case A of telelem -> project; _ -> hex end,
    Otp = [filename:dirname(filename:dirname(F))
           || F <- filelib:wildcard(filename:join([code:lib_dir(), N ++ "-*", "ebin", N ++ ".app"]))],
    [{runtime, Rt} || filelib:is_regular(filename:join([Rt, "ebin", N ++ ".app"]))] ++
    [{BuildSrc, Build} || filelib:is_regular(filename:join([Build, "ebin", N ++ ".app"]))] ++
    [{elixir, filename:join(?ELIXIR_LIB, N)}
     || filelib:is_regular(filename:join([?ELIXIR_LIB, N, "ebin", N ++ ".app"]))] ++
    [{otp, D} || D <- Otp].

app_props(File, A) ->
    case file:consult(File) of
        {ok, [{application, A, Props}]} when is_list(Props) ->
            V = proplists:get_value(vsn, Props),
            expect(is_list(V) andalso V =/= "", {app_vsn_missing, A}),
            Props;
        _ ->
            fail({app_file_invalid, A})
    end.

report_closure(Got, Absent) ->
    [io:format("rt-build: closure ~s ~s ~s~n", [A, V, S]) || {A, V, S} <- Got],
    [io:format("rt-build: closure-absent ~s~n", [A]) || A <- Absent],
    ok.

%% Copy ebin/APP.app and exactly the .beam of each module the .app declares (refused
%% if one is missing), nothing else from ebin/: OTP's asn1 ebin, for example, also
%% ships the undeclared ASN.1 compiler (asn1ct*, asn1_db), and OTP ebins carry .appup
%% files; neither enters the artifact. A declared module that `mix compile` consolidated
%% (a protocol, with the implementations of this build fixed in it) is taken from
%% Consolidated instead; do_check requires that of every protocol. Then priv/ (if
%% present) as a tree. Symlinks in the source are followed (Mix links
%% _build/prod/lib/APP/priv to deps/APP/priv); the copy has only regular files and
%% directories.
copy_app(A, Src, Dst, Consolidated) ->
    N = atom_to_list(A),
    SrcEbin = filename:join(Src, "ebin"),
    DstEbin = filename:join(Dst, "ebin"),
    Props = app_props(filename:join(SrcEbin, N ++ ".app"), A),
    ok = filelib:ensure_path(DstEbin),
    Files = [N ++ ".app" | [atom_to_list(M) ++ ".beam" || M <- proplists:get_value(modules, Props, [])]],
    lists:foreach(
      fun(F) ->
              S = filename:join(SrcEbin, F),
              expect(filelib:is_regular(S), {declared_file_missing, A, F}),
              C = filename:join(Consolidated, F),
              From = case filelib:is_regular(C) of true -> C; false -> S end,
              {ok, _} = file:copy(From, filename:join(DstEbin, F)),
              ok = file:change_mode(filename:join(DstEbin, F), 8#644)
      end, Files),
    Priv = filename:join(Src, "priv"),
    case filelib:is_dir(Priv) of
        true -> copy_tree(Priv, filename:join(Dst, "priv"));
        false -> ok
    end.

copy_tree(Src, Dst) ->
    ok = filelib:ensure_path(Dst),
    {ok, Names} = file:list_dir(Src),
    lists:foreach(
      fun(N) ->
              S = filename:join(Src, N),
              D = filename:join(Dst, N),
              case file:read_file_info(S) of
                  {ok, #file_info{type = directory}} -> copy_tree(S, D);
                  {ok, #file_info{type = regular, mode = Mode}} ->
                      {ok, _} = file:copy(S, D),
                      ok = file:change_mode(D, Mode band 8#755);
                  _ -> fail({unsupported_file_type, S})
              end
      end, lists:sort(Names)).

rel_term(Erts, Got) ->
    {release, {?REL_NAME, ?REL_VSN}, {erts, Erts}, [{A, V} || {A, V, _} <- Got]}.

%% ------------------------------------------------------------------------------------
%% check (reads only RT)

check([Rt, ClosureFile, SysConfig]) ->
    run(fun() ->
                {ok, Bytes} = file:read_file(SysConfig),
                expect(sha256(Bytes) =:= ?SYS_CONFIG_SHA256, sys_config_source_digest_mismatch),
                do_check(Rt, ClosureFile)
        end);
check(_) ->
    usage().

do_check(Rt, ClosureFile) ->
    {Erts, Want, _Absent} = read_closure(ClosureFile),
    Names = [atom_to_list(A) ++ "-" ++ V || {A, V, _} <- Want],
    expect(ls(Rt) =:= ["lib", "releases"], rt_listing),
    expect(ls(filename:join(Rt, "lib")) =:= lists:sort(Names), lib_listing),
    expect(ls(filename:join(Rt, "releases")) =:= [?REL_VSN], releases_listing),
    RelDir = filename:join([Rt, "releases", ?REL_VSN]),
    expect(ls(RelDir) =:= ?RELEASE_FILES, release_files),
    ok("listings: lib/ is exactly the closure, releases/0.1.0 is exactly "
       "sys.config telelem.boot telelem.rel telelem.script"),
    lists:foreach(
      fun({A, V, _}) ->
              Dir = filename:join([Rt, "lib", atom_to_list(A) ++ "-" ++ V]),
              Sub = ls(Dir),
              expect(Sub =:= ["ebin"] orelse Sub =:= ["ebin", "priv"], {app_dir_listing, A}),
              Props = app_props(filename:join([Dir, "ebin", atom_to_list(A) ++ ".app"]), A),
              expect(proplists:get_value(vsn, Props) =:= V, {app_vsn_mismatch, A}),
              Mods = proplists:get_value(modules, Props, []),
              Ebin = lists:sort([atom_to_list(A) ++ ".app" | [atom_to_list(M) ++ ".beam" || M <- Mods]]),
              expect(length(Ebin) =:= length(lists:usort(Ebin)), {app_modules_duplicate, A}),
              expect(ls(filename:join(Dir, "ebin")) =:= Ebin, {app_ebin_listing, A})
      end, Want),
    ok("each lib/APP-VSN/ebin is exactly APP.app (naming APP, with VSN) plus one .beam "
       "per declared module"),
    HookApp = filename:join([Rt, "lib", "telelem_runtime-0.1.0", "ebin", "telelem_runtime.app"]),
    expect(file:consult(HookApp) =:= {ok, [?HOOK_APP]}, hook_app_term),
    ok("lib/telelem_runtime-0.1.0/ebin/telelem_runtime.app is exactly the reviewed hook app"),
    check_hook_decision(filename:join([Rt, "lib", "telelem_runtime-0.1.0", "ebin",
                                       "telelem_runtime_app"])),
    check_protocols(filelib:wildcard(filename:join([Rt, "lib", "*", "ebin", "*.beam"]))),
    {ok, [Rel]} = file:consult(filename:join(RelDir, "telelem.rel")),
    expect(Rel =:= rel_term(Erts, Want), rel_mismatch),
    ok("telelem.rel is {release,{\"telelem\",\"0.1.0\"},{erts,\"" ++ Erts ++ "\"},CLOSURE}"),
    {ok, [Script]} = file:consult(filename:join(RelDir, "telelem.script")),
    {ok, Boot} = file:read_file(filename:join(RelDir, "telelem.boot")),
    expect(binary_to_term(Boot) =:= Script, boot_script_mismatch),
    ok("telelem.boot decodes to exactly the telelem.script term"),
    check_script(Script, Want),
    {ok, Cfg} = file:read_file(filename:join(RelDir, "sys.config")),
    expect(sha256(Cfg) =:= ?SYS_CONFIG_SHA256, sys_config_digest_mismatch),
    expect(file:consult(filename:join(RelDir, "sys.config")) =:= {ok, [?SYS_CONFIG]}, sys_config_term),
    ok("releases/0.1.0/sys.config sha256 " ++ ?SYS_CONFIG_SHA256 ++ " and term exact"),
    walk(Rt),
    ok("no symlinks, no " ++ string:join(?DENIED_SUFFIXES, " ") ++ " files"),
    io:format("rt-build: CHECK_PASS~n").

%% Load the artifact's compiled hook beam (by absolute path, into this checker VM,
%% where nothing calls start/2) and exercise its pure decision functions: only exactly
%% `ok` continues; every refusal, malformed or unknown value and every exception class
%% leads to `refuse` (start/2 then halts with status 5). The halt itself is not run
%% here; scripts/runtime/verify observes it in the config refusal control.
check_hook_decision(BeamBase) ->
    M = telelem_runtime_app,
    expect(code:load_abs(BeamBase) =:= {module, M}, hook_beam_load),
    expect(code:which(M) =:= BeamBase ++ ".beam", hook_beam_path),
    expect(lists:sort(M:module_info(exports)) =:=
               [{guarded, 1}, {init, 1}, {module_info, 0}, {module_info, 1}, {outcome, 1},
                {start, 2}, {stop, 1}], hook_exports),
    expect(M:outcome(ok) =:= continue, hook_outcome_ok),
    Others = [{refuse, [handlers_unexpected]}, {refuse, []}, {refuse, not_a_list}, refuse,
              raised, error, {error, x}, {ok, ok}, {ok}, okay, 'OK', "ok", <<"ok">>, [ok],
              undefined, 0, self()],
    expect(lists:all(fun(X) -> M:outcome(X) =:= refuse end, Others), hook_outcome_other),
    expect(M:guarded(fun() -> ok end) =:= ok, hook_guarded_ok),
    expect(M:guarded(fun() -> {refuse, [x]} end) =:= {refuse, [x]}, hook_guarded_value),
    Raises = [fun() -> throw(ok) end, fun() -> erlang:error(ok) end, fun() -> exit(ok) end,
              fun() -> exit(normal) end, fun() -> erlang:error(undef) end],
    expect(lists:all(fun(F) -> M:guarded(F) =:= raised andalso
                                   M:outcome(M:guarded(F)) =:= refuse end, Raises),
           hook_guarded_raises),
    ok("hook beam decision: only exactly ok continues; refusals, unknown values and "
       "throw/error/exit (including throw(ok), exit(normal)) refuse").

%% Every protocol (a module that exports '__protocol__'/1) says, loaded by absolute path
%% into this checker VM, that it is consolidated.
check_protocols(Beams) ->
    Exports = fun(F) ->
                      case beam_lib:chunks(F, [exports]) of
                          {ok, {M, [{exports, E}]}} -> {M, E};
                          _ -> fail({beam_unreadable, F})
                      end
              end,
    Protocols = [{M, filename:rootname(F)}
                 || F <- Beams, {M, E} <- [Exports(F)], lists:member({'__protocol__', 1}, E)],
    expect(Protocols =/= [], protocols_missing),
    lists:foreach(
      fun({M, Base}) ->
              expect(code:load_abs(Base) =:= {module, M}, {protocol_beam_load, M}),
              expect(M:'__protocol__'('consolidated?') =:= true, {protocol_not_consolidated, M})
      end, Protocols),
    ok("protocols: all " ++ integer_to_list(length(Protocols)) ++ " are consolidated").

%% Boot instructions: every path is under $TELELEM/lib; the loaded and started app sets
%% are exactly the closure; no .erlang evaluation; nothing but the boot sequence.
check_script({script, {?REL_NAME, ?REL_VSN}, Instrs}, Want) ->
    Apps = lists:sort([A || {A, _, _} <- Want]),
    Paths = lists:append([P || {path, P} <- Instrs]),
    Prefix = "$" ++ ?BOOT_VAR ++ "/lib/",
    expect(Paths =/= [] andalso lists:all(fun(P) -> lists:prefix(Prefix, P) end, Paths),
           script_path_outside_boot_var),
    %% kernel is loaded by the application_controller kernel process; every other app
    %% by an application:load apply.
    KernelAc = [ok || {kernelProcess, application_controller,
                       {application_controller, start, [{application, kernel, _}]}} <- Instrs],
    expect(KernelAc =:= [ok], script_kernel_load),
    Loaded = lists:sort([A || {apply, {application, load, [{application, A, _}]}} <- Instrs]),
    expect(Loaded =:= Apps -- [kernel], script_loaded_set),
    KProcs = lists:sort([N || {kernelProcess, N, _} <- Instrs]),
    expect(KProcs =:= [application_controller, heart, logger], {script_kernel_processes, KProcs}),
    StartOrder = [A || {apply, {application, start_boot, [A, permanent]}} <- Instrs],
    expect(lists:sort(StartOrder) =:= Apps, script_started_set),
    %% The boot hook (logger containment) is the last application started, after every
    %% dependency, and the last instruction before {progress, started}.
    expect(lists:last(StartOrder) =:= telelem_runtime, script_hook_not_last),
    expect(lists:nthtail(length(Instrs) - 2, Instrs) =:=
               [{apply, {application, start_boot, [telelem_runtime, permanent]}},
                {progress, started}], script_tail),
    Applies = [M || {apply, {M, _, _}} <- Instrs],
    expect(lists:usort(Applies) =:= [application], script_apply_other_than_application),
    expect([I || I = {apply, {c, erlangrc, _}} <- Instrs] =:= [], script_erlangrc),
    Kinds = lists:usort([element(1, I) || I <- Instrs]),
    expect(Kinds -- [preLoaded, progress, path, primLoad, kernel_load_completed,
                     kernelProcess, apply] =:= [], {script_instruction_kinds, Kinds}),
    ok("telelem.script: every path under $TELELEM/lib, load and start_boot sets equal the "
       "closure (all permanent), telelem_runtime started last, only application:* applies, "
       "no c:erlangrc");
check_script(_, _) ->
    fail(script_header).

%% ------------------------------------------------------------------------------------
%% probe_boot (verification only; writes OUTDIR/telelem_verify.boot and
%% OUTDIR/telelem_untreated.boot, never into RT)

%% The artifact boots in embedded mode, where nothing is autoloaded, so the probe has to
%% be loaded by the boot script itself.
%%   telelem_verify.boot    = RT's telelem.script with exactly {path, ["/probe"]} and
%%                            {primLoad, [telelem_rt_probe]} inserted right before
%%                            {progress, modules_loaded}. The next {path, ...} of the
%%                            original script sets the code path back to $TELELEM/lib.
%%   telelem_untreated.boot = telelem_verify.boot without exactly its one
%%                            {apply, {application, start_boot, [telelem_runtime,
%%                            permanent]}}: the hook app is loaded but not started, so
%%                            the containment step does not run (the refusal control).
%% Each delta is checked against the original script term.
probe_boot([Rt, OutDir]) ->
    run(fun() ->
                {ok, [{script, Id, Instrs} = Orig]} =
                    file:consult(filename:join([Rt, "releases", ?REL_VSN, "telelem.script"])),
                {ok, Boot} = file:read_file(filename:join([Rt, "releases", ?REL_VSN, "telelem.boot"])),
                expect(binary_to_term(Boot) =:= Orig, boot_script_mismatch),
                Add = [{path, ["/probe"]}, {primLoad, [telelem_rt_probe]}],
                expect(not lists:any(fun(I) -> lists:member(I, Instrs) end, Add), probe_in_script),
                {Before, After} = lists:splitwith(fun(I) -> I =/= {progress, modules_loaded} end, Instrs),
                expect(After =/= [] andalso length([I || I = {progress, modules_loaded} <- Instrs]) =:= 1,
                       script_modules_loaded_marker),
                Verify = Before ++ Add ++ After,
                expect({script, Id, Verify -- Add} =:= Orig, probe_boot_delta),
                Hook = {apply, {application, start_boot, [telelem_runtime, permanent]}},
                expect(length([I || I <- Verify, I =:= Hook]) =:= 1, hook_start_count),
                Untreated = Verify -- [Hook],
                expect(length(Untreated) =:= length(Verify) - 1 andalso
                           [ok || {apply, {application, load, [{application, telelem_runtime, _}]}}
                                      <- Untreated] =:= [ok], untreated_delta),
                lists:foreach(
                  fun({Name, Script}) ->
                          Out = filename:join(OutDir, Name),
                          expect(not filelib:is_file(Out), probe_boot_exists),
                          ok = file:write_file(Out, term_to_binary({script, Id, Script}))
                  end, [{"telelem_verify.boot", Verify}, {"telelem_untreated.boot", Untreated}]),
                ok("telelem_verify.boot = telelem.boot + {path,[\"/probe\"]}, "
                   "{primLoad,[telelem_rt_probe]} before {progress,modules_loaded}"),
                ok("telelem_untreated.boot = telelem_verify.boot without the one "
                   "start_boot of telelem_runtime (loaded, not started)")
        end);
probe_boot(_) ->
    usage().

walk(Dir) ->
    lists:foreach(
      fun(N) ->
              P = filename:join(Dir, N),
              case file:read_link_info(P) of
                  {ok, #file_info{type = directory}} -> walk(P);
                  {ok, #file_info{type = regular}} ->
                      expect(not lists:any(fun(S) -> lists:suffix(S, N) end, ?DENIED_SUFFIXES),
                             {denied_file, P});
                  _ -> fail({not_regular_or_dir, P})
              end
      end, ls(Dir)).

%% ------------------------------------------------------------------------------------
%% helpers

%% app-closure: "erts VSN", then "APP VSN SOURCE" lines (SOURCE otp|elixir|hex|project|runtime)
%% in the order resolve/1 returns, then optional "absent APP" lines. # comments.
read_closure(File) ->
    {ok, Bin} = file:read_file(File),
    Lines = [string:split(L, " ", all)
             || L <- string:split(binary_to_list(Bin), "\n", all),
                L =/= "", hd(L) =/= $#],
    case Lines of
        [["erts", Erts] | Rest] ->
            Apps = [{list_to_atom(A), V, list_to_atom(S)}
                    || [A, V, S] <- Rest, lists:member(S, ["otp", "elixir", "hex", "project", "runtime"])],
            Absent = [list_to_atom(A) || ["absent", A] <- Rest],
            expect(length(Apps) + length(Absent) =:= length(Rest), closure_file_invalid),
            {Erts, Apps, lists:usort(Absent)};
        _ ->
            fail(closure_file_invalid)
    end.

ls(Dir) ->
    case file:list_dir(Dir) of
        {ok, Names} -> lists:sort(Names);
        _ -> fail({unreadable_dir, Dir})
    end.

sha256(Bin) -> hex(crypto:hash(sha256, Bin)).

hex(Bin) -> string:lowercase(binary_to_list(binary:encode_hex(Bin))).

ok(Msg) -> io:format("rt-build: ok ~ts~n", [Msg]).

expect(true, _) -> ok;
expect(_, Code) -> fail(Code).

fail(Code) -> throw({rt_refused, Code}).

run(F) ->
    try
        F(),
        erlang:halt(0)
    catch
        throw:{rt_refused, Code} ->
            io:format("rt-build: REFUSED ~0tp~n", [Code]),
            erlang:halt(3);
        C:R ->
            io:format("rt-build: REFUSED internal ~0tp~n", [{C, R}]),
            erlang:halt(3)
    end.

usage() ->
    io:format("rt-build: usage error~n"),
    erlang:halt(2).
