#include "CrustaceanFeedStreams.h"

extern "C" {
uint64_t crustacean_feed_progress_run(CrustaceanFeedProgressDesk*, int64_t version, CrustaceanCompletion);
uint64_t crustacean_feed_relay_run(CrustaceanFeedRelayDesk*, CrustaceanCompletion);
uint64_t crustacean_feed_follow_run(CrustaceanFeedFollowDesk*, double shortestPause, CrustaceanCompletion);
uint64_t crustacean_feed_registry_run(CrustaceanFeedRegistryDesk*, int64_t begin, double rest, CrustaceanCompletion);
uint64_t crustacean_feed_record_run(CrustaceanFeedRecordDesk*, int64_t version, CrustaceanCompletion);
uint64_t crustacean_feed_popping_run(CrustaceanFeedPoppingDesk*, double patience, CrustaceanCompletion);
uint64_t crustacean_feed_overlap_run(CrustaceanFeedOverlapDesk*, int64_t mostPlaces, double rest, CrustaceanCompletion);
uint64_t crustacean_feed_pace_run(CrustaceanFeedPaceDesk*, double batch, double rest, CrustaceanCompletion);
uint64_t crustacean_feed_flush_run(CrustaceanFeedFlushDesk*, CrustaceanCompletion);
uint64_t crustacean_feed_shelf_run(CrustaceanFeedShelfDesk*, double expiry, CrustaceanCompletion);
uint64_t crustacean_feed_filling_run(CrustaceanFeedFillingDesk*, CrustaceanCompletion);

void crustacean_feed_progress_drop(CrustaceanFeedProgressDesk* desk) {
	delete desk;
}
int64_t crustacean_feed_progress_end(CrustaceanFeedProgressDesk* desk) {
	return desk->end();
}
int64_t crustacean_feed_progress_returned(CrustaceanFeedProgressDesk* desk) {
	return desk->returned();
}
int64_t crustacean_feed_progress_most_seen(CrustaceanFeedProgressDesk* desk) {
	return desk->mostSeen();
}
int32_t crustacean_feed_progress_is_caught_up(CrustaceanFeedProgressDesk* desk) {
	return desk->isCaughtUp();
}
int32_t crustacean_feed_progress_is_consumed(CrustaceanFeedProgressDesk* desk) {
	return desk->isConsumed();
}
CrustaceanOperation* crustacean_feed_progress_servers_reach(CrustaceanFeedProgressDesk* desk, int64_t version) {
	return toOperation(desk->serversReach(version));
}
CrustaceanOperation* crustacean_feed_progress_servers_drained(CrustaceanFeedProgressDesk* desk) {
	const Optional<Future<Void>> work = desk->serversDrained();
	return work.present() ? toOperation(work.get()) : nullptr;
}
CrustaceanOperation* crustacean_feed_progress_returns(CrustaceanFeedProgressDesk* desk, int64_t version) {
	return toOperation(desk->returns(version));
}
CrustaceanOperation* crustacean_feed_progress_consumed(CrustaceanFeedProgressDesk* desk) {
	return toOperation(desk->consumed());
}
CrustaceanOperation* crustacean_feed_progress_restarted(CrustaceanFeedProgressDesk* desk) {
	return toOperation(desk->restarted());
}
CrustaceanOperation* crustacean_feed_progress_standing_changed(CrustaceanFeedProgressDesk* desk) {
	return toOperation(desk->standingChanged());
}
void crustacean_feed_progress_advance(CrustaceanFeedProgressDesk* desk, int64_t version) {
	desk->advance(version);
}

void crustacean_feed_relay_drop(CrustaceanFeedRelayDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_feed_relay_failed(CrustaceanFeedRelayDesk* desk) {
	return toOperation(desk->failed());
}
int32_t crustacean_feed_relay_is_current(CrustaceanFeedRelayDesk* desk) {
	return desk->isCurrent();
}
int32_t crustacean_feed_relay_is_consumed(CrustaceanFeedRelayDesk* desk) {
	return desk->isConsumed();
}
CrustaceanOperation* crustacean_feed_relay_consumed(CrustaceanFeedRelayDesk* desk) {
	return toOperation(desk->consumed());
}
int64_t crustacean_feed_relay_returned(CrustaceanFeedRelayDesk* desk) {
	return desk->returned();
}
int64_t crustacean_feed_relay_next(CrustaceanFeedRelayDesk* desk) {
	return desk->next();
}
void crustacean_feed_relay_advance(CrustaceanFeedRelayDesk* desk, int64_t version) {
	desk->advance(version);
}
CrustaceanOperation* crustacean_feed_relay_hear(CrustaceanFeedRelayDesk* desk) {
	return desk->hear();
}
CrustaceanFeedDelivery crustacean_feed_relay_adopt(CrustaceanFeedRelayDesk* desk) {
	return desk->adopt();
}
void crustacean_feed_relay_deliver(CrustaceanFeedRelayDesk* desk) {
	desk->deliver();
}
void crustacean_feed_relay_catch_up(CrustaceanFeedRelayDesk* desk) {
	desk->catchUp();
}
int64_t crustacean_feed_relay_server_version(CrustaceanFeedRelayDesk* desk) {
	return desk->serverVersion();
}
void crustacean_feed_relay_raise_server(CrustaceanFeedRelayDesk* desk, int64_t version) {
	desk->raiseServer(version);
}

void crustacean_feed_follow_drop(CrustaceanFeedFollowDesk* desk) {
	delete desk;
}
int64_t crustacean_feed_follow_begin(CrustaceanFeedFollowDesk* desk) {
	return desk->begin();
}
void crustacean_feed_follow_start_over(CrustaceanFeedFollowDesk* desk) {
	desk->startOver();
}
CrustaceanOperation* crustacean_feed_follow_find_range(CrustaceanFeedFollowDesk* desk) {
	return toOperation(desk->findRange());
}
CrustaceanOperation* crustacean_feed_follow_locate(CrustaceanFeedFollowDesk* desk) {
	return toOperation(desk->locate());
}
CrustaceanOutcome crustacean_feed_follow_settle_places(CrustaceanFeedFollowDesk* desk) {
	return attempted([&] { return desk->settlePlaces(); });
}
void crustacean_feed_follow_failed_replicas(CrustaceanFeedFollowDesk* desk, size_t place, CrustaceanCollector<int32_t> failed) {
	for (const int32_t replica : desk->failedReplicas(place)) {
		failed(replica);
	}
}
void crustacean_feed_follow_choose(CrustaceanFeedFollowDesk* desk, size_t place, size_t replica) {
	desk->choose(place, replica);
}
CrustaceanOperation* crustacean_feed_follow_stumble(CrustaceanFeedFollowDesk* desk) {
	const Optional<Future<Void>> work = desk->stumble();
	return work.present() ? toOperation(work.get()) : nullptr;
}
CrustaceanOperation* crustacean_feed_follow_await_replica(CrustaceanFeedFollowDesk* desk, size_t place) {
	return toOperation(desk->awaitReplica(place));
}
CrustaceanOperation* crustacean_feed_follow_read(CrustaceanFeedFollowDesk* desk) {
	return toOperation(desk->read());
}
void crustacean_feed_follow_let_go(CrustaceanFeedFollowDesk* desk) {
	desk->letGo();
}
void crustacean_feed_follow_count_fatal(CrustaceanFeedFollowDesk* desk) {
	desk->countFatal();
}
void crustacean_feed_follow_end_mutations(CrustaceanFeedFollowDesk* desk, CrustaceanOutcome fault) {
	desk->endMutations(toError(fault));
}
void crustacean_feed_follow_end_progress(CrustaceanFeedFollowDesk* desk, CrustaceanOutcome fault) {
	desk->endProgress(toError(fault));
}
void crustacean_feed_follow_fall_behind(CrustaceanFeedFollowDesk* desk) {
	desk->fallBehind();
}
void crustacean_feed_follow_forget(CrustaceanFeedFollowDesk* desk) {
	desk->forget();
}
void crustacean_feed_follow_lament_retry(CrustaceanFeedFollowDesk* desk, CrustaceanOutcome fault, int32_t isMoving) {
	desk->lamentRetry(toError(fault), isMoving);
}
void crustacean_feed_follow_lament_end(CrustaceanFeedFollowDesk* desk, CrustaceanOutcome fault) {
	desk->lamentEnd(toError(fault));
}

void crustacean_feed_registry_drop(CrustaceanFeedRegistryDesk* desk) {
	delete desk;
}
int32_t crustacean_feed_registry_is_cached(CrustaceanFeedRegistryDesk* desk) {
	return desk->isCached();
}
CrustaceanOutcome crustacean_feed_registry_prepare(CrustaceanFeedRegistryDesk* desk) {
	return attempted([&] { desk->prepare(); });
}
CrustaceanOperation* crustacean_feed_registry_read_version(CrustaceanFeedRegistryDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_feed_registry_reset(CrustaceanFeedRegistryDesk* desk) {
	desk->reset();
}
CrustaceanOperation* crustacean_feed_registry_read(CrustaceanFeedRegistryDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanFeedEntry crustacean_feed_registry_entry(CrustaceanFeedRegistryDesk* desk) {
	return desk->entry();
}
void crustacean_feed_registry_complain(CrustaceanFeedRegistryDesk* desk) {
	desk->complain();
}
CrustaceanOutcome crustacean_feed_registry_keep(CrustaceanFeedRegistryDesk* desk) {
	return attempted([&] { desk->keep(); });
}
CrustaceanOperation* crustacean_feed_registry_recover(CrustaceanFeedRegistryDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_feed_record_drop(CrustaceanFeedRecordDesk* desk) {
	delete desk;
}
CrustaceanOutcome crustacean_feed_record_prepare(CrustaceanFeedRecordDesk* desk) {
	return attempted([&] { desk->prepare(); });
}
CrustaceanOperation* crustacean_feed_record_read(CrustaceanFeedRecordDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanFeedEntry crustacean_feed_record_entry(CrustaceanFeedRecordDesk* desk) {
	return desk->entry();
}
CrustaceanOutcome crustacean_feed_record_popped(CrustaceanFeedRecordDesk* desk) {
	return attempted([&] { return desk->popped(); });
}
void crustacean_feed_record_complain(CrustaceanFeedRecordDesk* desk) {
	desk->complain();
}
void crustacean_feed_record_write(CrustaceanFeedRecordDesk* desk) {
	desk->write();
}
CrustaceanOperation* crustacean_feed_record_commit(CrustaceanFeedRecordDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOperation* crustacean_feed_record_recover(CrustaceanFeedRecordDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_feed_popping_drop(CrustaceanFeedPoppingDesk* desk) {
	delete desk;
}
void crustacean_feed_popping_pop_cached(CrustaceanFeedPoppingDesk* desk) {
	desk->popCached();
}
CrustaceanOperation* crustacean_feed_popping_find_range(CrustaceanFeedPoppingDesk* desk) {
	return toOperation(desk->findRange());
}
CrustaceanOperation* crustacean_feed_popping_locate(CrustaceanFeedPoppingDesk* desk) {
	return toOperation(desk->locate());
}
int32_t crustacean_feed_popping_is_everyone_reachable(CrustaceanFeedPoppingDesk* desk) {
	return desk->isEveryoneReachable();
}
CrustaceanOperation* crustacean_feed_popping_ask(CrustaceanFeedPoppingDesk* desk) {
	return toOperation(desk->ask());
}
CrustaceanOperation* crustacean_feed_popping_pop_by_transaction(CrustaceanFeedPoppingDesk* desk) {
	return toOperation(desk->popByTransaction());
}
void crustacean_feed_popping_forget(CrustaceanFeedPoppingDesk* desk) {
	desk->forget();
}

void crustacean_feed_overlap_drop(CrustaceanFeedOverlapDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_feed_overlap_locate(CrustaceanFeedOverlapDesk* desk) {
	return toOperation(desk->locate());
}
void crustacean_feed_overlap_complain(CrustaceanFeedOverlapDesk* desk) {
	desk->complain();
}
CrustaceanOperation* crustacean_feed_overlap_ask(CrustaceanFeedOverlapDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_feed_overlap_forget(CrustaceanFeedOverlapDesk* desk) {
	desk->forget();
}

void crustacean_feed_pace_drop(CrustaceanFeedPaceDesk* desk) {
	delete desk;
}
int64_t crustacean_feed_pace_version(CrustaceanFeedPaceDesk* desk) {
	return desk->version();
}
int64_t crustacean_feed_pace_desired(CrustaceanFeedPaceDesk* desk) {
	return desk->desired();
}
CrustaceanOperation* crustacean_feed_pace_reaches(CrustaceanFeedPaceDesk* desk, int64_t version) {
	return toOperation(desk->reaches(version));
}
CrustaceanOperation* crustacean_feed_pace_desires(CrustaceanFeedPaceDesk* desk, int64_t version) {
	return toOperation(desk->desires(version));
}
CrustaceanOperation* crustacean_feed_pace_ask(CrustaceanFeedPaceDesk* desk, int64_t version) {
	return toOperation(desk->ask(version));
}
void crustacean_feed_pace_advance(CrustaceanFeedPaceDesk* desk, int64_t version) {
	desk->advance(version);
}

void crustacean_feed_flush_drop(CrustaceanFeedFlushDesk* desk) {
	delete desk;
}
int32_t crustacean_feed_flush_is_wanted(CrustaceanFeedFlushDesk* desk) {
	return desk->isWanted();
}
CrustaceanOperation* crustacean_feed_flush_changed(CrustaceanFeedFlushDesk* desk) {
	return toOperation(desk->changed());
}
void crustacean_feed_flush_begin(CrustaceanFeedFlushDesk* desk) {
	desk->begin();
}
CrustaceanOperation* crustacean_feed_flush_commit(CrustaceanFeedFlushDesk* desk) {
	return toOperation(desk->commit());
}

void crustacean_feed_shelf_drop(CrustaceanFeedShelfDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_feed_shelf_filled(CrustaceanFeedShelfDesk* desk) {
	return toOperation(desk->filled());
}
void crustacean_feed_shelf_uses(CrustaceanFeedShelfDesk* desk, CrustaceanCollector<CrustaceanFeedUse> uses) {
	for (const CrustaceanFeedUse& use : desk->uses()) {
		uses(use);
	}
}
void crustacean_feed_shelf_discard(CrustaceanFeedShelfDesk* desk, size_t position) {
	desk->discard(position);
}

void crustacean_feed_filling_drop(CrustaceanFeedFillingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_feed_filling_read(CrustaceanFeedFillingDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanOutcome crustacean_feed_filling_shelve(CrustaceanFeedFillingDesk* desk) {
	return attempted([&] { return desk->shelve(); });
}
}

Future<Void> crustaceanReachFeed(CrustaceanFeedProgressDesk* desk, Version version) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_progress_run(desk, version, completion);
	});
}

Future<Void> crustaceanRelayFeed(CrustaceanFeedRelayDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_relay_run(desk, completion);
	});
}

Future<Void> crustaceanFollowFeed(CrustaceanFeedFollowDesk* desk, double shortestPause) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_follow_run(desk, shortestPause, completion);
	});
}

Future<Void> crustaceanFindFeedRange(CrustaceanFeedRegistryDesk* desk, Version begin, double rest) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_registry_run(desk, begin, rest, completion);
	});
}

Future<Void> crustaceanPopFeedRecord(CrustaceanFeedRecordDesk* desk, Version version) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_record_run(desk, version, completion);
	});
}

Future<Void> crustaceanPopFeed(CrustaceanFeedPoppingDesk* desk, double patience) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_popping_run(desk, patience, completion);
	});
}

Future<Void> crustaceanFindOverlapping(CrustaceanFeedOverlapDesk* desk, int64_t mostPlaces, double rest) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_overlap_run(desk, mostPlaces, rest, completion);
	});
}

Future<Void> crustaceanKeepFeedPace(CrustaceanFeedPaceDesk* desk, double batch, double rest) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_pace_run(desk, batch, rest, completion);
	});
}

Future<Void> crustaceanFlushFeedCache(CrustaceanFeedFlushDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_flush_run(desk, completion);
	});
}

Future<Void> crustaceanTidyFeedCache(CrustaceanFeedShelfDesk* desk, double expiry) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_shelf_run(desk, expiry, completion);
	});
}

Future<Void> crustaceanFillFeedCache(CrustaceanFeedFillingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_filling_run(desk, completion);
	});
}
