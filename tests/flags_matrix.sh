#!/bin/sh
# make test-flags: build and test each of the 16 combinations of the DISABLE_* flags, in build/.
# Per combination: make, make test, make test-e2e (E2E=0 skips it); with LINT=1 also make lint. Prints one line
# per combination, keeps the log of a failed one, rebuilds the default build at the end, and fails
# if any combination failed. E2E_JOBS sets the e2e parallelism (default: CPU count).
set -u

jobs=${E2E_JOBS:-$(nproc)}
logs=$(mktemp -d)
failed=0
for persistence in 0 1; do
  for fault_tolerance in 0 1; do
    for consistency in 0 1; do
      for logging in 0 1; do
        flags=
        [ "$logging" = 1 ] && flags="$flags DISABLE_LOGGING=1"
        [ "$consistency" = 1 ] && flags="$flags DISABLE_CONSISTENCY=1"
        [ "$fault_tolerance" = 1 ] && flags="$flags DISABLE_FAULT_TOLERANCE=1"
        [ "$persistence" = 1 ] && flags="$flags DISABLE_PERSISTENCE=1"
        name=$(echo "${flags:- none}" | sed 's/ DISABLE_/ /g; s/=1//g; s/^ //; s/ /,/g' | tr 'A-Z' 'a-z')
        log="$logs/$name.log"
        start=$(date +%s)
        step=build
        # shellcheck disable=SC2086 # flags is a list of make arguments
        if make -j"$(nproc)" $flags >"$log" 2>&1 &&
          step=test && make $flags test >>"$log" 2>&1 &&
          { [ "${E2E:-1}" = 0 ] || { step=e2e && make $flags test-e2e E2E_JOBS="$jobs" >>"$log" 2>&1; }; } &&
          { [ "${LINT:-0}" != 1 ] || { step=lint && make $flags lint TIDYFLAGS='--warnings-as-errors=*' >>"$log" 2>&1; }; }; then
          cases=$(grep -o '[0-9]*/[0-9]* cp cases ok' "$log" | tail -1)
          printf 'ok    %4ss  %-45s %s\n' "$(($(date +%s) - start))" "$name" "$cases"
          rm -f "$log"
        else
          printf 'FAIL  %4ss  %-45s at %s, log: %s\n' "$(($(date +%s) - start))" "$name" "$step" "$log"
          failed=1
        fi
      done
    done
  done
done
make -j"$(nproc)" >/dev/null 2>&1 || failed=1
[ "$failed" = 0 ] && rm -rf "$logs"
exit "$failed"
