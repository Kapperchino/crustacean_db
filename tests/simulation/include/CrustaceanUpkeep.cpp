#include "CrustaceanUpkeep.h"

struct CrustaceanBorder {
	CrustaceanKey key;
	CrustaceanCacheMark mark;
};

extern "C" {
uint64_t crustacean_upkeep_relabeling_run(CrustaceanUpkeepRelabelingDesk*, CrustaceanCompletion);
uint64_t crustacean_upkeep_following_run(CrustaceanUpkeepFollowingDesk*, CrustaceanCompletion);
uint64_t crustacean_upkeep_quarantine_run(CrustaceanUpkeepQuarantineDesk*, CrustaceanCompletion);
uint64_t crustacean_upkeep_greeting_run(CrustaceanUpkeepGreetingDesk*, CrustaceanCompletion);

void crustacean_upkeep_relabeling_drop(CrustaceanUpkeepRelabelingDesk* desk) {
	delete desk;
}
void crustacean_upkeep_relabeling_let_go(CrustaceanUpkeepRelabelingDesk* desk) {
	desk->letGo();
}
CrustaceanOperation* crustacean_upkeep_relabeling_triggered(CrustaceanUpkeepRelabelingDesk* desk) {
	return toOperation(desk->triggered());
}
void crustacean_upkeep_relabeling_renew(CrustaceanUpkeepRelabelingDesk* desk) {
	desk->renew();
}
CrustaceanOperation* crustacean_upkeep_relabeling_read(CrustaceanUpkeepRelabelingDesk* desk) {
	return toOperation(desk->read());
}
void crustacean_upkeep_relabeling_borders(CrustaceanUpkeepRelabelingDesk* desk, CrustaceanCollector<CrustaceanBorder> borders) {
	for (const auto& border : desk->borders()) {
		borders({ toCrustacean(border.first), border.second });
	}
}
void crustacean_upkeep_relabeling_relabel(CrustaceanUpkeepRelabelingDesk* desk, CrustaceanSpan span) {
	desk->relabel(KeyRangeRef(toRef(span.begin), toRef(span.end)));
}
void crustacean_upkeep_relabeling_forget_servers(CrustaceanUpkeepRelabelingDesk* desk) {
	desk->forgetServers();
}
CrustaceanOperation* crustacean_upkeep_relabeling_recover(CrustaceanUpkeepRelabelingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_upkeep_relabeling_complain(CrustaceanUpkeepRelabelingDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}

void crustacean_upkeep_following_drop(CrustaceanUpkeepFollowingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_upkeep_following_triggered(CrustaceanUpkeepFollowingDesk* desk) {
	return toOperation(desk->triggered());
}
CrustaceanOperation* crustacean_upkeep_following_refresh(CrustaceanUpkeepFollowingDesk* desk) {
	return toOperation(desk->refresh());
}
CrustaceanOperation* crustacean_upkeep_following_adopt(CrustaceanUpkeepFollowingDesk* desk) {
	return toOperation(desk->adopt());
}
void crustacean_upkeep_following_relax(CrustaceanUpkeepFollowingDesk* desk) {
	desk->relax();
}
CrustaceanOperation* crustacean_upkeep_following_recover(CrustaceanUpkeepFollowingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
CrustaceanOperation* crustacean_upkeep_following_back_off(CrustaceanUpkeepFollowingDesk* desk) {
	return toOperation(desk->backOff());
}
void crustacean_upkeep_following_complain(CrustaceanUpkeepFollowingDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}

void crustacean_upkeep_quarantine_drop(CrustaceanUpkeepQuarantineDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_upkeep_quarantine_hear(CrustaceanUpkeepQuarantineDesk* desk) {
	return desk->hear();
}
int32_t crustacean_upkeep_quarantine_suspect(CrustaceanUpkeepQuarantineDesk* desk) {
	return desk->suspect();
}
void crustacean_upkeep_quarantine_begin(CrustaceanUpkeepQuarantineDesk* desk) {
	desk->begin();
}
void crustacean_upkeep_quarantine_write(CrustaceanUpkeepQuarantineDesk* desk) {
	desk->write();
}
CrustaceanOperation* crustacean_upkeep_quarantine_commit(CrustaceanUpkeepQuarantineDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_upkeep_quarantine_recover(CrustaceanUpkeepQuarantineDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_upkeep_quarantine_give_up(CrustaceanUpkeepQuarantineDesk* desk) {
	desk->giveUp();
}
void crustacean_upkeep_quarantine_let_go(CrustaceanUpkeepQuarantineDesk* desk) {
	desk->letGo();
}

void crustacean_upkeep_greeting_drop(CrustaceanUpkeepGreetingDesk* desk) {
	delete desk;
}
int32_t crustacean_upkeep_greeting_coordinator(CrustaceanUpkeepGreetingDesk* desk) {
	return desk->coordinator();
}
CrustaceanOperation* crustacean_upkeep_greeting_changed(CrustaceanUpkeepGreetingDesk* desk) {
	return toOperation(desk->changed());
}
CrustaceanOperation* crustacean_upkeep_greeting_resolve(CrustaceanUpkeepGreetingDesk* desk) {
	const Optional<Future<Void>> work = desk->resolve();
	return work.present() ? toOperation(work.get()) : nullptr;
}
void crustacean_upkeep_greeting_connect(CrustaceanUpkeepGreetingDesk* desk) {
	desk->connect();
}
CrustaceanOperation* crustacean_upkeep_greeting_answered(CrustaceanUpkeepGreetingDesk* desk) {
	return toOperation(desk->answered());
}
int32_t crustacean_upkeep_greeting_answer(CrustaceanUpkeepGreetingDesk* desk) {
	return desk->answer();
}
CrustaceanOperation* crustacean_upkeep_greeting_packet_seen(CrustaceanUpkeepGreetingDesk* desk) {
	return toOperation(desk->packetSeen());
}
int32_t crustacean_upkeep_greeting_packet(CrustaceanUpkeepGreetingDesk* desk) {
	return desk->packet();
}
}

Future<Void> crustaceanRelabelCaches(CrustaceanUpkeepRelabelingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upkeep_relabeling_run(desk, completion);
	});
}

Future<Void> crustaceanFollowCaches(CrustaceanUpkeepFollowingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upkeep_following_run(desk, completion);
	});
}

Future<Void> crustaceanQuarantineTwins(CrustaceanUpkeepQuarantineDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upkeep_quarantine_run(desk, completion);
	});
}

Future<Void> crustaceanGreetCluster(CrustaceanUpkeepGreetingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upkeep_greeting_run(desk, completion);
	});
}
