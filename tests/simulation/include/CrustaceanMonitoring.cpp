#include "CrustaceanMonitoring.h"

template <class T>
static CrustaceanOperation* perhapsStarted(const Optional<Future<T>>& work) {
	return work.present() ? toOperation(work.get()) : nullptr;
}

extern "C" {
uint64_t crustacean_electorate_watch(CrustaceanElectorateDesk*, CrustaceanCompletion);
uint64_t crustacean_follower_follow(CrustaceanFollowerDesk*, double longestAge, CrustaceanCompletion);
uint64_t crustacean_registrant_register(CrustaceanRegistrantDesk*, double reconnectionDelay, CrustaceanCompletion);

void crustacean_electorate_drop(CrustaceanElectorateDesk* desk) {
	delete desk;
}
size_t crustacean_electorate_coordinators(CrustaceanElectorateDesk* desk) {
	return desk->coordinators();
}
CrustaceanOperation* crustacean_electorate_ask(CrustaceanElectorateDesk* desk, size_t coordinator) {
	return toOperation(desk->ask(coordinator));
}
CrustaceanNomination crustacean_electorate_adopt(CrustaceanElectorateDesk* desk, size_t coordinator) {
	return desk->adopt(coordinator);
}
CrustaceanOperation* crustacean_electorate_companion(CrustaceanElectorateDesk* desk) {
	return perhapsStarted(desk->companion());
}
CrustaceanOutcome crustacean_electorate_judge(CrustaceanElectorateDesk* desk, CrustaceanElection* election) {
	return attempted([&] { *election = desk->judge(); });
}
CrustaceanOperation* crustacean_electorate_keep_connection(CrustaceanElectorateDesk* desk) {
	return perhapsStarted(desk->keepConnection());
}
void crustacean_electorate_proclaim(CrustaceanElectorateDesk* desk) {
	desk->proclaim();
}

void crustacean_follower_drop(CrustaceanFollowerDesk* desk) {
	delete desk;
}
int32_t crustacean_follower_is_led(CrustaceanFollowerDesk* desk) {
	return desk->isLed();
}
CrustaceanOperation* crustacean_follower_leader_changed(CrustaceanFollowerDesk* desk) {
	return toOperation(desk->leaderChanged());
}
void crustacean_follower_renew_request(CrustaceanFollowerDesk* desk) {
	desk->renewRequest();
}
void crustacean_follower_reuse_request(CrustaceanFollowerDesk* desk) {
	desk->reuseRequest();
}
CrustaceanOperation* crustacean_follower_ask(CrustaceanFollowerDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_follower_adopt(CrustaceanFollowerDesk* desk) {
	desk->adopt();
}

void crustacean_registrant_drop(CrustaceanRegistrantDesk* desk) {
	delete desk;
}
size_t crustacean_registrant_coordinators(CrustaceanRegistrantDesk* desk) {
	return desk->coordinators();
}
void crustacean_registrant_prepare(CrustaceanRegistrantDesk* desk, size_t coordinator) {
	desk->prepare(coordinator);
}
CrustaceanOperation* crustacean_registrant_compare_file(CrustaceanRegistrantDesk* desk) {
	return perhapsStarted(desk->compareFile());
}
size_t crustacean_registrant_stored_coordinators(CrustaceanRegistrantDesk* desk) {
	return desk->storedCoordinators();
}
CrustaceanOperation* crustacean_registrant_adopt_file(CrustaceanRegistrantDesk* desk) {
	return toOperation(desk->adoptFile());
}
void crustacean_registrant_report_stale_file(CrustaceanRegistrantDesk* desk, CrustaceanStaleness staleness) {
	desk->reportStaleFile(staleness);
}
CrustaceanOperation* crustacean_registrant_ask(CrustaceanRegistrantDesk* desk) {
	return toOperation(desk->ask());
}
CrustaceanOutcome crustacean_registrant_hear(CrustaceanRegistrantDesk* desk, CrustaceanRegistrationReply* reply) {
	return attempted([&] { *reply = desk->hear(); });
}
CrustaceanOperation* crustacean_registrant_keep_connection(CrustaceanRegistrantDesk* desk) {
	return perhapsStarted(desk->keepConnection());
}
void crustacean_registrant_proclaim(CrustaceanRegistrantDesk* desk) {
	desk->proclaim();
}
}

Future<Void> crustaceanWatchElection(CrustaceanElectorateDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_electorate_watch(desk, completion); });
}

Future<Void> crustaceanFollowLeader(CrustaceanFollowerDesk* desk, double longestAge) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_follower_follow(desk, longestAge, completion); });
}

Future<Void> crustaceanRegister(CrustaceanRegistrantDesk* desk, double reconnectionDelay) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_registrant_register(desk, reconnectionDelay, completion);
	});
}
