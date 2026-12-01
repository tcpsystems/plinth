### Fixed

- `keel`: run `go vet`, race tests, lint and the dependency budget in
  `tools/keel-gate.sh` inside the module, vet and test `telemetry` from the
  same script, and run it in CI; the script previously checked only the root
  module.
