#!/bin/bash
set -u -o pipefail

USAGE="usage: CRUSTACEAN_REFERENCE_SERVER=<original fdbserver> CRUSTACEAN_REFERENCE_CONSOLE=<original fdbcli> \\
       prove-log.sh [-j <side by side>] [-r <rounds>] [-s <seed>] [-o <folder for the outputs>] <kind>...

kinds (one round is one or two kills and takes 15 to 20 seconds, the control at the end about 40):
  one          one native log, the log alone is killed
  cluster      one native log, every process is killed at once
  exchange     the same, original and native program take turns on the files
  value        killed while it spills by value, and again while it catches up
  reference    killed while it spills by reference, and again while it catches up
  clear        killed in the middle of a large clear
  clearswap    the same, original and native program take turns on the files
  two          two native logs
  three        three native logs, stragglers, one down for good
  mixed        three logs, original and native, taking turns on the files
  regions      two regions with a satellite and log routers
  displaced    a displaced log is asked again while it deletes its files
  control      the check must notice a wiped queue tail
  refusal      a cluster without Redwood logs is refused and told why
  damage       ten and more damages to the queue, judged as the original does
  onward       a log that goes on after damage keeps what it acknowledges
  full         a full disk
  original     the campaign 'cluster' with an original log, for comparison
  classes      the classes log and transaction get logs and nothing else (12 layouts, 70 seconds)
  soak         three minutes of load each: disk and memory are let go as by the original
  speed        commits per second and latency next to the original; run it alone
  kills        all kinds that kill: one to displaced
Every campaign of kills ends with a control of its own: it wipes the end of every log queue and fails if the
check does not notice."

test_of() {
	case $1 in
	one) echo log acknowledged_commits_outlive_a_killed_log ;;
	cluster) echo log acknowledged_commits_outlive_a_killed_cluster ;;
	exchange) echo log original_and_native_logs_take_over_each_others_files ;;
	value) echo log acknowledged_commits_outlive_a_log_killed_while_it_spills_by_value ;;
	reference) echo log acknowledged_commits_outlive_a_log_killed_while_it_spills_by_reference ;;
	clear) echo log a_log_killed_in_the_middle_of_a_large_clear_goes_on_with_it ;;
	clearswap) echo log the_other_program_goes_on_with_a_large_clear ;;
	two) echo log acknowledged_commits_outlive_killed_logs_of_a_native_pair ;;
	three) echo log acknowledged_commits_outlive_killed_logs_of_three_natives ;;
	mixed) echo log acknowledged_commits_outlive_killed_logs_of_two_natives_and_an_original ;;
	regions) echo log native_logs_serve_two_regions_and_a_satellite ;;
	displaced) echo log a_log_that_was_just_displaced_answers_the_next_recruitment ;;
	control) echo log a_wiped_tail_is_noticed_with ;;
	refusal) echo log a_log_withdraws_until_the_cluster_keeps_its_logs_in_redwood ;;
	damage) echo log_damage queue_is_judged_like_the_original_does ;;
	onward) echo log_damage a_log_that_goes_on_after_damage_keeps_what_it_acknowledges ;;
	full) echo log_damage a_full_disk_ends_the_log_and_loses_nothing ;;
	original) echo log an_original_log_goes_through_the_same_campaign ;;
	classes) echo log the_classes_log_and_transaction_get_logs_and_nothing_else ;;
	soak) echo log a_native_log_lets_go_of_disk_and_memory_like_the_original ;;
	speed) echo log commits_per_second_and_latency_next_to_the_original ;;
	*) echo unknown ;;
	esac
}

prove() {
	local kind=$1 suite name
	read -r suite name < <(test_of "$kind")
	local binary=PROVE_$suite
	mkdir -p "$PROVE_OUTPUT/$kind"
	TMPDIR=$PROVE_OUTPUT/$kind "${!binary}" --ignored --nocapture --test-threads 1 "$name" 2>&1 |
		tee "$PROVE_OUTPUT/$kind.txt" | awk -v kind="$kind" '{ print "[" kind "] " $0; fflush() }'
	local status=${PIPESTATUS[0]}
	echo "[$kind] ended with $status"
	return "$status"
}

if [ "${1:-}" = --prove-one ]; then
	prove "$2"
	exit
fi

side_by_side=1
output=
while getopts j:r:s:o: option; do
	case $option in
	j) side_by_side=$OPTARG ;;
	r) export CRUSTACEAN_ROUNDS=$OPTARG ;;
	s) export CRUSTACEAN_SEED=$OPTARG ;;
	o) output=$OPTARG ;;
	*) echo "$USAGE" && exit 2 ;;
	esac
done
shift $((OPTIND - 1))
[ $# -gt 0 ] && [ -n "${CRUSTACEAN_REFERENCE_SERVER:-}" ] && [ -n "${CRUSTACEAN_REFERENCE_CONSOLE:-}" ] || {
	echo "$USAGE"
	exit 2
}

kinds=()
for kind in "$@"; do
	case $kind in
	kills) kinds+=(one cluster exchange value reference clear clearswap two three mixed regions displaced) ;;
	*) kinds+=("$kind") ;;
	esac
done
for kind in "${kinds[@]}"; do
	[ "$(test_of "$kind")" != unknown ] || {
		echo "unknown kind: $kind" && echo "$USAGE"
		exit 2
	}
done

cd "$(dirname "$0")/../../.." || exit 2
built=$(cargo --offline test --release -p crustacean-native-worker --test log --test log_damage --no-run 2>&1) || {
	echo "$built"
	exit 2
}
binary() {
	local found
	found=$(echo "$built" | sed -n "s/.*tests\/$1\.rs (\(.*\)).*/\1/p")
	case $found in
	/*) echo "$found" ;;
	*) echo "$PWD/$found" ;;
	esac
}
export PROVE_log PROVE_log_damage PROVE_OUTPUT
PROVE_log=$(binary log)
PROVE_log_damage=$(binary log_damage)
PROVE_OUTPUT=${output:-$(mktemp -d "${TMPDIR:-/tmp}/prove-log.XXXXXX")}
mkdir -p "$PROVE_OUTPUT"
echo "outputs in $PROVE_OUTPUT"

printf '%s\n' "${kinds[@]}" | xargs -P "$side_by_side" -I{} "$PWD/crates/native_worker/tests/prove-log.sh" --prove-one {}
status=$?
echo
for kind in "${kinds[@]}"; do
	grep -h "^RESULT\|seen as it should be" "$PROVE_OUTPUT/$kind.txt" | grep "^RESULT" || true
	grep -h "^test result" "$PROVE_OUTPUT/$kind.txt" | sed "s/^/[$kind] /"
done
[ $status -eq 0 ] && echo "everything held" || echo "SOMETHING FAILED"
exit $status
