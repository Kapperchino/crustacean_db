#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanStorageFeedTypes.h"

class CrustaceanFeedPop : NonCopyable {
public:
	CrustaceanFeedPop(StorageServer* data, ChangeFeedPopRequest const& request) : data(data), request(request) {}

	StorageServer* const data;
	const ChangeFeedPopRequest request;
	Reference<ChangeFeedInfo> feed;
};

extern "C" {
void crustacean_storage_feed_pop_drop(CrustaceanFeedPop* self) {
	delete self;
}
int64_t crustacean_storage_feed_pop_version(CrustaceanFeedPop* self) {
	return self->request.version;
}
CrustaceanOperation* crustacean_storage_feed_pop_reached(CrustaceanFeedPop* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
CrustaceanOutcome crustacean_storage_feed_pop_check(CrustaceanFeedPop* self) {
	return self->data->isReadable(self->request.range) ? CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 }
	                                                   : failed(wrong_shard_server());
}
CrustaceanFeedPoppable crustacean_storage_feed_pop_feed(CrustaceanFeedPop* self) {
	auto found = self->data->uidChangeFeed.find(self->request.rangeID);
	if (found == self->data->uidChangeFeed.end()) {
		return {};
	}
	self->feed = found->second;
	return { self->feed->emptyVersion, self->feed->storageVersion, self->feed->destroyed, 1 };
}
void crustacean_storage_feed_pop_report(CrustaceanFeedPop* self) {
	TraceEvent(SevDebug, "ChangeFeedPopQuery", self->data->thisServerID)
	    .detail("FeedID", self->request.rangeID)
	    .detail("Version", self->request.version)
	    .detail("SSVersion", self->data->version.get())
	    .detail("Range", self->request.range);
}
void crustacean_storage_feed_pop_pop(CrustaceanFeedPop* self) {
	ChangeFeedInfo& feed = *self->feed;
	feed.emptyVersion = self->request.version - 1;
	while (!feed.mutations.empty() && feed.mutations.front().version < self->request.version) {
		feed.mutations.pop_front();
	}
}
int64_t crustacean_storage_feed_pop_record(CrustaceanFeedPop* self) {
	StorageServer* data = self->data;
	ChangeFeedInfo& feed = *self->feed;
	const Version version = data->data().getLatestVersion();
	auto&& log = data->addVersionToMutationLog(version);
	data->addMutationToMutationLog(
	    log,
	    MutationRef(MutationRef::SetValue,
	                persistChangeFeedKeys.begin.toString() + feed.id.toString(),
	                changeFeedSSValue(feed.range, feed.emptyVersion + 1, feed.stopVersion, feed.metadataVersion)));
	return version;
}
void crustacean_storage_feed_pop_clear_stored(CrustaceanFeedPop* self) {
	StorageServer* data = self->data;
	const Key id = self->feed->id;
	++data->counters.kvSystemClearRanges;
	auto&& log = data->addVersionToMutationLog(data->data().getLatestVersion());
	data->addMutationToMutationLog(log,
	                               MutationRef(MutationRef::ClearRange,
	                                           changeFeedDurableKey(id, 0),
	                                           changeFeedDurableKey(id, self->request.version)));
}
void crustacean_storage_feed_pop_forget_stored(CrustaceanFeedPop* self) {
	self->feed->storageVersion = invalidVersion;
	self->feed->durableVersion = invalidVersion;
}
CrustaceanOperation* crustacean_storage_feed_pop_made_durable(CrustaceanFeedPop* self, int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
void crustacean_storage_feed_pop_send(CrustaceanFeedPop* self) {
	self->request.reply.send(Void());
}
void crustacean_storage_feed_pop_fail(CrustaceanFeedPop* self, CrustaceanOutcome outcome) {
	self->request.reply.sendError(toError(outcome));
}
uint64_t crustacean_storage_feed_pop_run(CrustaceanFeedPop*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> changeFeedPopQ(StorageServer* data, ChangeFeedPopRequest const& request) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_pop_run(new CrustaceanFeedPop(data, request), server, completion);
	});
}
