#include "CrustaceanEpoch.h"
#include "fdbrpc/simulator.h"

Future<Void> crustaceanHoldForOldGenerations(size_t oldGenerations) {
	const CrustaceanBacklog backlog{ oldGenerations,
		                             CLIENT_KNOBS->MAX_GENERATIONS_OVERRIDE,
		                             CLIENT_KNOBS->MAX_GENERATIONS,
		                             CLIENT_KNOBS->RECOVERY_DELAY_START_GENERATION,
		                             CLIENT_KNOBS->RECOVERY_DELAY_SECONDS_PER_GENERATION,
		                             CLIENT_KNOBS->MAX_GENERATIONS_SIM,
		                             [] { disableConnectionFailures("TooManyGenerations"); } };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_hold_for_old_generations(backlog, completion);
	});
}

Version crustaceanFirstVersion(Version previousEnd, int64_t gap, Version floor) {
	return crustacean_first_version(previousEnd, gap, floor);
}
