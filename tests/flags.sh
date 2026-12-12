# Sourced by the shell tests: feature_off NAME is true when the build in build/ turned feature
# NAME off (logging, consistency, fault_tolerance, persistence; see build/.flags and the Makefile).
feature_off() {
  grep -qw "$1" "${KV_FLAGS_FILE:-build/.flags}" 2>/dev/null
}
