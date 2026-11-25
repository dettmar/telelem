%% Boot hook of the listener-free compiled runtime (scripts/runtime/README.md).
%%
%% The `telelem_runtime` application depends on `telelem` (and so, transitively, on
%% every application in the closure, ssl included), so the boot script starts it last
%% and it can only start once all of them are running. Its start/2 runs the
%% serving-owned pre-listener step Telelem.Serve.LoggerContainment.contain/0 and
%% nothing else.
%%
%% Only the exact result `ok` continues (and then only if the empty supervisor
%% starts). Every other outcome halts the VM at once with status 5:
%%   - {refuse, Codes}, any other returned value, or a malformed one;
%%   - an exception of any class (error, exit, throw) from contain/0;
%%   - start/2 called with any type or arguments (no clause can fail);
%%   - the supervisor failing to start.
%% The halt does not depend on reporting: nothing is written (no stderr line, no
%% logger call) and erlang:halt/2 is called with {flush, false}, so it does not wait
%% for any port output to drain. A refusal is visible only as exit status 5.
%%
%% It does not return {error, _}: init ignores the result of
%% application:start_boot/2, so a failed start would be logged and the boot would
%% simply continue (observed on the pinned OTP with the config refusal control).
%% If contain/0 never returns, the boot never completes (nothing after it runs).
-module(telelem_runtime_app).
-behaviour(application).
-behaviour(supervisor).

-export([start/2, stop/1, init/1]).
%% Exported for the static check (telelem_rt_build:check/1), which calls them on the
%% compiled artifact beam with synthetic inputs. Pure: no side effects.
-export([outcome/1, guarded/1]).

-define(REFUSED_STATUS, 5).

start(_Type, _Args) ->
    case outcome(guarded(fun 'Elixir.Telelem.Serve.LoggerContainment':contain/0)) of
        continue ->
            case catch supervisor:start_link(?MODULE, []) of
                {ok, Pid} when is_pid(Pid) -> {ok, Pid};
                _ -> halt_refused()
            end;
        _ ->
            halt_refused()
    end.

stop(_State) ->
    ok.

init([]) ->
    {ok, {#{strategy => one_for_one, intensity => 0, period => 1}, []}}.

%% Only exactly `ok` continues.
outcome(ok) -> continue;
outcome(_) -> refuse.

%% The fun's result, or `raised` for an exception of any class.
guarded(Fun) ->
    try Fun()
    catch _:_ -> raised
    end.

halt_refused() ->
    erlang:halt(?REFUSED_STATUS, [{flush, false}]).
