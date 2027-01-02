# Runs offline via `scripts/mix test`. Tests must not need network access,
# external inference or provider credentials; reproduce a run with --seed.

# Load every module of the loaded applications first, as the gateway's embedded mode does
# at boot. Otherwise a module is loaded at its first use, through the one code server. The
# first async tests run while the other test files still compile and keep it busy, so a
# first call could wait for hundreds of milliseconds, longer than some tests' deadlines.
# Modules without a file here (parts of Hex and OTP that are not installed) do not matter.
_ =
  :code.ensure_modules_loaded(
    for {app, _, _} <- Application.loaded_applications(),
        module <- Application.spec(app, :modules),
        do: module
  )

ExUnit.start()
