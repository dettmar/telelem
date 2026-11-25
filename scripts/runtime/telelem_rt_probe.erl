%% Verification-only probe for the compiled runtime artifact (scripts/runtime/verify).
%% It is NOT part of the artifact and does no containment itself. verify compiles it
%% into a separate directory and boots the artifact in embedded mode with one of two
%% verification boots (telelem_rt_build:probe_boot/1): telelem_verify = the artifact's
%% telelem.boot plus exactly {path,["/probe"]} and {primLoad,[telelem_rt_probe]};
%% telelem_untreated = that without the start of the telelem_runtime hook app (the
%% containment step does not run: the untreated refusal control). The boot is started
%% with `-s telelem_rt_probe main`. init runs that after the boot script; main/0 only
%% spawns the observer and returns, so init can finish. The observer waits (bounded)
%% for init's status {started, started} and then observes.
%%
%% It prints one fixed code per line on stdout (fixed atoms mapped to fixed text, never
%% runtime terms), then halts 0. It changes no Logger, telemetry or application state.
%% verify compares the whole stdout with the expected sequence for the run (treatment
%% or control), and requires empty stderr and exit 0.
%%
%% What it observes is the state after start, in this one VM. It does not observe
%% anything printed or logged before it runs, and it is not a silence guarantee.
-module(telelem_rt_probe).
-export([main/0]).

-define(RT, "/rt").
-define(BOOT_TREATED, "/probe/telelem_verify").
-define(BOOT_UNTREATED, "/probe/telelem_untreated").
-define(SYS_CONFIG, "/rt/releases/0.1.0/sys.config").
-define(REL, "/rt/releases/0.1.0/telelem.rel").

main() ->
    _ = spawn(fun observer/0),
    ok.

observer() ->
    case wait_started(500) of
        ok -> run_checks();
        timeout -> say("BOOT_NOT_STARTED")
    end,
    erlang:halt(0).

wait_started(0) -> timeout;
wait_started(N) ->
    case init:get_status() of
        {started, started} -> ok;
        _ -> receive after 10 -> wait_started(N - 1) end
    end.

run_checks() ->
    say("BOOT_STARTED"),
    lists:foreach(fun(F) ->
                          try say(F()) catch _:_ -> say("CHECK_RAISED") end
                  end,
                  [fun args/0, fun config_arg/0, fun mode/0, fun distribution/0, fun apps/0,
                   fun hook/0, fun code_path/0, fun loaded/0, fun step_code/0,
                   fun dev_tools/0, fun kernel_env/0, fun elixir_logger_env/0,
                   fun primary_level/0, fun handlers/0, fun module_levels/0,
                   fun diagnostics/0, fun telemetry_registry/0, fun sockets/0]).

say(Code) -> io:put_chars([Code, $\n]).

%% The real beam.smp argv (/proc/self/cmdline), compared with the exact command verify
%% issues for each run, and beam.smp is the container's PID 1. init consumes -s, -run
%% and -eval itself (init:get_argument/1 never reports them), so only the kernel's
%% view of argv shows that nothing else is on the command line.
-define(ARGV(Boot),
        ["/usr/local/lib/erlang/erts-16.4.0.7/bin/beam.smp", "--",
         "-root", "/usr/local/lib/erlang", "-bindir", "/usr/local/lib/erlang/erts-16.4.0.7/bin",
         "-progname", "erl", "--", "-home", "/nonexistent", "--",
         "-mode", "embedded", "-boot_var", "TELELEM", "/rt", "-noshell", "-noinput",
         "-boot", Boot, "-config", ?SYS_CONFIG, "-s", "telelem_rt_probe", "main", "--", ""]).

args() ->
    {ok, Bin} = file:read_file("/proc/self/cmdline"),
    Argv = [binary_to_list(A) || A <- binary:split(Bin, <<0>>, [global])],
    Init = lists:member(init:get_argument(boot), [{ok, [[?BOOT_TREATED]]}, {ok, [[?BOOT_UNTREATED]]}])
        andalso init:get_argument(boot_var) =:= {ok, [["TELELEM", ?RT]]}
        andalso init:get_argument(mode) =:= {ok, [["embedded"]]}
        andalso init:get_argument(pa) =:= error
        andalso init:get_argument(pz) =:= error
        andalso init:get_plain_arguments() =:= [],
    Pid1 = os:getpid() =:= "1",
    if
        not (Init andalso Pid1) -> "ARGV_UNEXPECTED";
        Argv =:= ?ARGV(?BOOT_TREATED) -> "ARGV_EXACT_TREATED_BOOT_PID_1";
        Argv =:= ?ARGV(?BOOT_UNTREATED) -> "ARGV_EXACT_UNTREATED_BOOT_PID_1";
        true -> "ARGV_UNEXPECTED"
    end.

config_arg() ->
    case init:get_argument(config) of
        {ok, [[?SYS_CONFIG]]} -> "CONFIG_ARG_ARTIFACT";
        {ok, [[_]]} -> "CONFIG_ARG_OTHER_SINGLE";
        _ -> "CONFIG_ARG_UNEXPECTED"
    end.

mode() ->
    case code:get_mode() of
        embedded -> "CODE_MODE_EMBEDDED";
        interactive -> "CODE_MODE_INTERACTIVE";
        _ -> "CODE_MODE_OTHER"
    end.

distribution() ->
    pick(node() =:= nonode@nohost andalso not erlang:is_alive(), "NOT_DISTRIBUTED", "DISTRIBUTED").

%% Started applications (names and versions) are exactly the .rel's, or exactly the
%% .rel's without the telelem_runtime hook (untreated boot).
apps() ->
    {ok, [{release, _, _, RelApps}]} = file:consult(?REL),
    Started = lists:sort([{A, V} || {A, _, V} <- application:which_applications()]),
    Rel = lists:sort(RelApps),
    NoHook = Rel -- [{telelem_runtime, "0.1.0"}],
    if
        Started =:= Rel -> "APPS_STARTED_EQUAL_REL";
        Started =:= NoHook -> "APPS_STARTED_EQUAL_REL_EXCEPT_HOOK";
        true -> "APPS_STARTED_DIFFER_REL"
    end.

%% The telelem_runtime hook application is running in this VM (its start/2 returned
%% only after contain/0 gave exactly ok and its supervisor started).
hook() ->
    case lists:keyfind(telelem_runtime, 1, application:which_applications()) of
        {telelem_runtime, _, "0.1.0"} -> "HOOK_RUNNING";
        false -> "HOOK_NOT_RUNNING";
        _ -> "HOOK_OTHER"
    end.

%% The hook, the containment step and Diagnostics loaded in this VM are exactly the
%% artifact's beam files: each is loaded from /rt/lib/... and its loaded md5 equals
%% beam_lib:md5/1 of that file now (rt/ is in the manifest identity).
step_code() ->
    Mods = [{telelem_runtime_app, "telelem_runtime-0.1.0"},
            {'Elixir.Telelem.Serve.LoggerContainment', "telelem-0.1.0"},
            {'Elixir.Telelem.Serve.Diagnostics', "telelem-0.1.0"}],
    Ok = lists:all(
           fun({M, Dir}) ->
                   F = ?RT ++ "/lib/" ++ Dir ++ "/ebin/" ++ atom_to_list(M) ++ ".beam",
                   code:is_loaded(M) =:= {file, F} andalso
                       beam_lib:md5(F) =:= {ok, {M, M:module_info(md5)}}
           end, Mods),
    pick(Ok, "HOOK_CONTAINMENT_DIAGNOSTICS_CODE_IS_ARTIFACT_BEAMS", "STEP_CODE_OTHER").

%% The code path is exactly the artifact's lib/APP-VSN/ebin dirs, one per .rel app.
code_path() ->
    {ok, [{release, _, _, RelApps}]} = file:consult(?REL),
    Want = lists:sort([?RT ++ "/lib/" ++ atom_to_list(A) ++ "-" ++ V ++ "/ebin" || {A, V} <- RelApps]),
    pick(lists:sort(code:get_path()) =:= Want, "CODE_PATH_EXACTLY_ARTIFACT", "CODE_PATH_OTHER").

%% Every loaded module is preloaded (in ERTS) or was loaded from the artifact, except
%% this probe, which the verification boot loaded from /probe.
loaded() ->
    Ok = lists:all(fun({telelem_rt_probe, F}) -> F =:= "/probe/telelem_rt_probe.beam";
                      ({_, preloaded}) -> true;
                      ({_, F}) when is_list(F) -> lists:prefix(?RT ++ "/lib/", F);
                      (_) -> false
                   end, code:all_loaded()),
    pick(Ok, "LOADED_FROM_ARTIFACT_OR_PRELOADED", "LOADED_FROM_ELSEWHERE").

%% Mix, IEx, ExUnit and StreamData are not available at all.
dev_tools() ->
    Ok = lists:all(fun(M) -> code:which(M) =:= non_existing end,
                   ['Elixir.Mix', 'Elixir.Mix.Project', 'Elixir.IEx', 'Elixir.ExUnit',
                    'Elixir.StreamData'])
        andalso code:lib_dir(mix) =:= {error, bad_name},
    pick(Ok, "MIX_IEX_EXUNIT_ABSENT", "DEV_TOOLS_PRESENT").

kernel_env() ->
    Ok = application:get_env(kernel, logger_level) =:= {ok, none}
        andalso application:get_env(kernel, error_logger) =:= {ok, silent}
        andalso application:get_env(kernel, logger) =:= undefined,
    pick(Ok, "KERNEL_ENV_LEVEL_NONE_ERROR_LOGGER_SILENT_NO_HANDLER_CONFIG", "KERNEL_ENV_OTHER").

elixir_logger_env() ->
    case {application:get_env(logger, level), application:get_env(logger, default_handler)} of
        {{ok, none}, {ok, false}} -> "ELIXIR_LOGGER_ENV_LEVEL_NONE_DEFAULT_HANDLER_FALSE";
        {undefined, undefined} -> "ELIXIR_LOGGER_ENV_ABSENT";
        _ -> "ELIXIR_LOGGER_ENV_OTHER"
    end.

primary_level() ->
    case maps:get(level, logger:get_primary_config(), undefined) of
        none -> "PRIMARY_NONE";
        all -> "PRIMARY_ALL";
        debug -> "PRIMARY_DEBUG";
        info -> "PRIMARY_INFO";
        notice -> "PRIMARY_NOTICE";
        warning -> "PRIMARY_WARNING";
        error -> "PRIMARY_ERROR";
        _ -> "PRIMARY_OTHER"
    end.

%% ssl_handler is what OTP ssl's ssl_app:start/2 adds (ssl 11.6.0.7, start_logger/0).
handlers() ->
    case lists:sort(logger:get_handler_ids()) of
        [] -> "HANDLERS_EMPTY";
        [default] -> "HANDLERS_DEFAULT_ONLY";
        [ssl_handler] -> "HANDLERS_SSL_HANDLER_ONLY";
        [default, ssl_handler] -> "HANDLERS_DEFAULT_AND_SSL_HANDLER";
        _ -> "HANDLERS_OTHER"
    end.

module_levels() ->
    case logger:get_module_level() of
        [] -> "MODULE_LEVELS_EMPTY";
        [{ssl_logger, debug}] -> "MODULE_LEVELS_SSL_LOGGER_DEBUG_ONLY";
        _ -> "MODULE_LEVELS_OTHER"
    end.

%% A fresh call, in this VM, of the repo's own unchanged fail-closed snapshot check
%% (the artifact's compiled Diagnostics; see step_code/0). Refusal
%% codes come from its closed set (Diagnostics.codes/0) and are printed as such.
diagnostics() ->
    D = 'Elixir.Telelem.Serve.Diagnostics',
    case D:check() of
        ok ->
            "DIAGNOSTICS_OK";
        {refuse, Codes} when is_list(Codes) ->
            Known = D:codes(),
            case lists:all(fun(C) -> lists:member(C, Known) end, Codes) of
                true -> string:join(["DIAGNOSTICS_REFUSE" | [atom_to_list(C) || C <- Codes]], " ");
                false -> "DIAGNOSTICS_REFUSE_UNKNOWN_CODE"
            end;
        _ ->
            "DIAGNOSTICS_OTHER"
    end.

telemetry_registry() ->
    case maps:get(telemetry_registry, 'Elixir.Telelem.Serve.Diagnostics':observe(), undefined) of
        ets -> "TELEMETRY_REGISTRY_ETS";
        persistent_term -> "TELEMETRY_REGISTRY_PERSISTENT_TERM";
        absent -> "TELEMETRY_REGISTRY_ABSENT";
        _ -> "TELEMETRY_REGISTRY_OTHER"
    end.

%% No inet port driver (tcp/udp/sctp) and no socket-module socket in this VM.
sockets() ->
    Inet = [P || P <- erlang:ports(),
                 case erlang:port_info(P, name) of
                     {name, N} -> lists:member(N, ["tcp_inet", "udp_inet", "sctp_inet"]);
                     _ -> false
                 end],
    pick(Inet =:= [] andalso socket:which_sockets() =:= [], "NO_INET_PORTS_NO_SOCKETS",
         "SOCKETS_PRESENT").

pick(true, Yes, _) -> Yes;
pick(_, _, No) -> No.
