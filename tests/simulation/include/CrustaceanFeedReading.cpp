#include "CrustaceanFeedReading.h"

extern "C" {
uint64_t crustacean_feed_part_run(CrustaceanFeedPartDesk*, int64_t begin, int64_t end, CrustaceanCompletion);
uint64_t crustacean_feed_gathering_run(CrustaceanFeedGatheringDesk*, CrustaceanCompletion);
uint64_t crustacean_feed_reader_run(CrustaceanFeedReaderDesk*, CrustaceanCompletion);
uint64_t crustacean_feed_twin_run(CrustaceanFeedTwinDesk*, double patience, CrustaceanCompletion);

void crustacean_feed_part_drop(CrustaceanFeedPartDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_feed_part_hear(CrustaceanFeedPartDesk* desk) {
	return desk->hear();
}
CrustaceanFeedArrival crustacean_feed_part_arrival(CrustaceanFeedPartDesk* desk) {
	return desk->arrival();
}
void crustacean_feed_part_adopt(CrustaceanFeedPartDesk* desk) {
	desk->adopt();
}
int32_t crustacean_feed_part_is_quiet(CrustaceanFeedPartDesk* desk) {
	return desk->isQuiet();
}
int32_t crustacean_feed_part_is_consumed(CrustaceanFeedPartDesk* desk) {
	return desk->isConsumed();
}
CrustaceanOperation* crustacean_feed_part_consumed(CrustaceanFeedPartDesk* desk) {
	return toOperation(desk->consumed());
}
void crustacean_feed_part_wish(CrustaceanFeedPartDesk* desk, int64_t version) {
	desk->wish(version);
}
CrustaceanFeedHead crustacean_feed_part_batch(CrustaceanFeedPartDesk* desk, size_t position) {
	return desk->batch(position);
}
void crustacean_feed_part_pass_on(CrustaceanFeedPartDesk* desk, size_t position) {
	desk->passOn(position);
}
int64_t crustacean_feed_part_pass_empty(CrustaceanFeedPartDesk* desk) {
	return desk->passEmpty();
}
void crustacean_feed_part_end(CrustaceanFeedPartDesk* desk, CrustaceanOutcome fault) {
	desk->end(toError(fault));
}
int32_t crustacean_feed_part_is_current(CrustaceanFeedPartDesk* desk) {
	return desk->isCurrent();
}
void crustacean_feed_part_catch_up(CrustaceanFeedPartDesk* desk) {
	desk->catchUp();
}
int64_t crustacean_feed_part_server_version(CrustaceanFeedPartDesk* desk) {
	return desk->serverVersion();
}
CrustaceanOperation* crustacean_feed_part_server_reaches(CrustaceanFeedPartDesk* desk, int64_t version) {
	return toOperation(desk->serverReaches(version));
}
void crustacean_feed_part_raise_server(CrustaceanFeedPartDesk* desk, int64_t version) {
	desk->raiseServer(version);
}

void crustacean_feed_gathering_drop(CrustaceanFeedGatheringDesk* desk) {
	delete desk;
}
size_t crustacean_feed_gathering_streams(CrustaceanFeedGatheringDesk* desk) {
	return desk->streamCount();
}
CrustaceanOperation* crustacean_feed_gathering_failed(CrustaceanFeedGatheringDesk* desk) {
	return toOperation(desk->failed());
}
CrustaceanOperation* crustacean_feed_gathering_hear(CrustaceanFeedGatheringDesk* desk, size_t stream) {
	return desk->hear(stream);
}
int32_t crustacean_feed_gathering_is_consumed(CrustaceanFeedGatheringDesk* desk) {
	return desk->isConsumed();
}
CrustaceanOperation* crustacean_feed_gathering_consumed(CrustaceanFeedGatheringDesk* desk) {
	return toOperation(desk->consumed());
}
int64_t crustacean_feed_gathering_returned(CrustaceanFeedGatheringDesk* desk) {
	return desk->returned();
}
void crustacean_feed_gathering_advance(CrustaceanFeedGatheringDesk* desk, int64_t version) {
	desk->advance(version);
}
int64_t crustacean_feed_gathering_next(CrustaceanFeedGatheringDesk* desk) {
	return desk->next();
}
CrustaceanFeedContent crustacean_feed_gathering_unite(CrustaceanFeedGatheringDesk* desk, CrustaceanItems<size_t> streams, int64_t version) {
	return desk->unite(streams, version);
}
void crustacean_feed_gathering_deliver(CrustaceanFeedGatheringDesk* desk) {
	desk->deliver();
}

void crustacean_feed_reader_drop(CrustaceanFeedReaderDesk* desk) {
	delete desk;
}
CrustaceanFeedStore crustacean_feed_reader_store(CrustaceanFeedReaderDesk* desk) {
	return desk->store();
}
CrustaceanOperation* crustacean_feed_reader_store_filled(CrustaceanFeedReaderDesk* desk) {
	return toOperation(desk->storeFilled());
}
CrustaceanOperation* crustacean_feed_reader_learn_prefix(CrustaceanFeedReaderDesk* desk) {
	return toOperation(desk->learnPrefix());
}
CrustaceanFeedCached crustacean_feed_reader_cached(CrustaceanFeedReaderDesk* desk) {
	return desk->cached();
}
CrustaceanFeedReadingSpan crustacean_feed_reader_reading(CrustaceanFeedReaderDesk* desk) {
	return desk->reading();
}
CrustaceanOperation* crustacean_feed_reader_load(CrustaceanFeedReaderDesk* desk) {
	return toOperation(desk->load());
}
CrustaceanFeedPage crustacean_feed_reader_page(CrustaceanFeedReaderDesk* desk) {
	return desk->page();
}
CrustaceanOutcome crustacean_feed_reader_send(CrustaceanFeedReaderDesk* desk, size_t row, CrustaceanFeedShipment* shipment) {
	return attempted([&] { *shipment = desk->send(row); });
}
CrustaceanOperation* crustacean_feed_reader_consumed(CrustaceanFeedReaderDesk* desk) {
	return toOperation(desk->consumed());
}
void crustacean_feed_reader_return_sent(CrustaceanFeedReaderDesk* desk) {
	desk->returnSent();
}
void crustacean_feed_reader_step(CrustaceanFeedReaderDesk* desk) {
	desk->step();
}
void crustacean_feed_reader_record(CrustaceanFeedReaderDesk* desk, CrustaceanFeedRecording recording) {
	desk->record(recording);
}
CrustaceanOperation* crustacean_feed_reader_follow(CrustaceanFeedReaderDesk* desk) {
	return toOperation(desk->follow());
}
void crustacean_feed_reader_end(CrustaceanFeedReaderDesk* desk, CrustaceanOutcome fault) {
	desk->end(toError(fault));
}
void crustacean_feed_reader_retire(CrustaceanFeedReaderDesk* desk) {
	desk->retire();
}

void crustacean_feed_twin_drop(CrustaceanFeedTwinDesk* desk) {
	delete desk;
}
CrustaceanFeedChecking* crustacean_feed_twin_check(CrustaceanFeedTwinDesk* desk) {
	return desk->checking();
}
CrustaceanOperation* crustacean_feed_twin_hear_storage(CrustaceanFeedTwinDesk* desk) {
	return desk->hearStorage();
}
CrustaceanOperation* crustacean_feed_twin_hear_test(CrustaceanFeedTwinDesk* desk) {
	return desk->hearTest();
}
void crustacean_feed_twin_adopt_test(CrustaceanFeedTwinDesk* desk) {
	desk->adoptTest();
}
void crustacean_feed_twin_count_timeout(CrustaceanFeedTwinDesk* desk) {
	desk->countTimeout();
}
void crustacean_feed_twin_blame(CrustaceanFeedTwinDesk* desk, CrustaceanFeedSide side, CrustaceanOutcome fault) {
	desk->blame(side, toError(fault));
}
void crustacean_feed_twin_record(CrustaceanFeedTwinDesk* desk, CrustaceanFeedDifference difference) {
	desk->record(difference);
}
void crustacean_feed_twin_complete(CrustaceanFeedTwinDesk* desk) {
	desk->complete();
}
}

Future<Void> crustaceanFollowFeedPart(CrustaceanFeedPartDesk* desk, Version begin, Version end) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_part_run(desk, begin, end, completion);
	});
}

Future<Void> crustaceanGatherFeed(CrustaceanFeedGatheringDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_gathering_run(desk, completion);
	});
}

Future<Void> crustaceanReadFeed(CrustaceanFeedReaderDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_reader_run(desk, completion);
	});
}

Future<Void> crustaceanCompareFeeds(CrustaceanFeedTwinDesk* desk, double patience) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_feed_twin_run(desk, patience, completion);
	});
}
