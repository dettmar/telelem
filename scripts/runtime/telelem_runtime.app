{application, telelem_runtime,
 [{description, "telelem listener-free runtime boot hook"},
  {vsn, "0.1.0"},
  {modules, [telelem_runtime_app]},
  {registered, []},
  {applications, [kernel, stdlib, ssl, telelem]},
  {mod, {telelem_runtime_app, []}}]}.
