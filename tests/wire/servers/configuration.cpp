#include "fdbclient/ConfigTransactionInterface.h"
#include "fdbserver/ConfigBroadcastInterface.h"
#include "fdbserver/ConfigFollowerInterface.h"

#include "../harness.h"
#include "areas.h"

namespace {

KnobValue knob(int index) {
	switch (index % 5) {
	case 0:
		return KnobValueRef::create(ParsedKnobValue(100 + index));
	case 1:
		return KnobValueRef::create(ParsedKnobValue(100.5 + index));
	case 2:
		return KnobValueRef::create(ParsedKnobValue(int64_t(1) << (40 + index)));
	case 3:
		return KnobValueRef::create(ParsedKnobValue(true));
	default:
		return KnobValueRef::create(ParsedKnobValue("text" + std::to_string(index)));
	}
}

ConfigKeyRef key(int index) {
	return ConfigKeyRef(index > 0 ? Optional<KeyRef>(numbered("class", index)) : Optional<KeyRef>(),
	                    numbered("knob", index));
}

std::map<ConfigKey, KnobValue> snapshot(int size, int first) {
	std::map<ConfigKey, KnobValue> entries;
	for (int index = 0; index < size; ++index) {
		entries[ConfigKey(key(index))] = knob(first + index);
	}
	return entries;
}

ConfigMutationRef change(int index) {
	KnobValue value = kept(knob(4 + index));
	return ConfigMutationRef(
	    key(index), index == 1 ? Optional<KnobValueRef>() : Optional<KnobValueRef>(value.contents()));
}

Standalone<VectorRef<VersionedConfigMutationRef>> changes(int size) {
	return packed<VersionedConfigMutationRef>(size, [](int index) {
		VersionedConfigMutationRef versioned;
		versioned.version = 200 + index;
		versioned.mutation = change(index);
		return versioned;
	});
}

Standalone<VectorRef<VersionedConfigCommitAnnotationRef>> annotations(int size) {
	return packed<VersionedConfigCommitAnnotationRef>(size, [](int index) {
		VersionedConfigCommitAnnotationRef versioned;
		versioned.version = 210 + index;
		versioned.annotation = ConfigCommitAnnotationRef(numbered("note", index), 220.5 + index);
		return versioned;
	});
}

ConfigGeneration generation() {
	return ConfigGeneration{ 1, 2 };
}

void transactions() {
	each("get_generation", [](int size) {
		return awaiting(ConfigTransactionGetGenerationRequest(3, maybe(size, Version(4))), 5);
	});
	answer("generation", ConfigTransactionGetGenerationReply(generation()));
	each("get", [](int size) { return awaiting(ConfigTransactionGetRequest(6, generation(), ConfigKey(key(size))), 7); });
	answer("nothing", ConfigTransactionGetReply());
	for (int index = 0; index < 5; ++index) {
		answer("value/" + std::to_string(index), ConfigTransactionGetReply(knob(index)));
	}
	each("commit", [](int size) {
		Arena arena;
		return awaiting(ConfigTransactionCommitRequest(8,
		                                               generation(),
		                                               packed<ConfigMutationRef>(arena, size, change),
		                                               ConfigCommitAnnotationRef("described"_sr, 9.5)),
		                10);
	});
	visit("get_classes", ConfigTransactionGetConfigClassesRequest(11, generation()));
	each_answer("classes", [](int size) {
		return ConfigTransactionGetConfigClassesReply(
		    packed<KeyRef>(size, [](int index) { return numbered("class", index); }));
	});
	each("get_knobs", [](int size) {
		return awaiting(ConfigTransactionGetKnobsRequest(12, generation(), maybe(size, Key("class"_sr))), 13);
	});
	each_answer("knobs", [](int size) {
		return ConfigTransactionGetKnobsReply(
		    packed<KeyRef>(size, [](int index) { return numbered("knob", index); }));
	});
}

void following() {
	visit("get_snapshot_and_changes", awaiting(ConfigFollowerGetSnapshotAndChangesRequest(14), 15));
	each_answer("snapshot_and_changes", [](int size) {
		return ConfigFollowerGetSnapshotAndChangesReply(16, snapshot(size, 0), changes(size), annotations(size));
	});
	visit("get_changes", awaiting(ConfigFollowerGetChangesRequest(17, 18), 19));
	each_answer("changes", [](int size) { return ConfigFollowerGetChangesReply(changes(size), annotations(size)); });
	visit("compact", awaiting(ConfigFollowerCompactRequest(20), 21));
	each("roll_forward", [](int size) {
		return awaiting(
		    ConfigFollowerRollforwardRequest(maybe(size, Version(22)), 23, 24, changes(size), annotations(size), true),
		    25);
	});
	visit("get_committed_version", awaiting(ConfigFollowerGetCommittedVersionRequest(), 26));
	answer("committed_version", ConfigFollowerGetCommittedVersionReply(true, 27, 28, 29));
	visit("lock", awaiting(ConfigFollowerLockRequest(30), 31));
}

void broadcasting() {
	each("broadcast_snapshot", [](int size) {
		return awaiting(ConfigBroadcastSnapshotRequest(32, snapshot(size, 2), 33.5), 34);
	});
	answer("snapshot_received", ConfigBroadcastSnapshotReply());
	each("broadcast_changes", [](int size) {
		return awaiting(ConfigBroadcastChangesRequest(35, changes(size), 36.5), 37);
	});
	answer("changes_received", ConfigBroadcastChangesReply());
	visit("get_registered", awaiting(ConfigBroadcastRegisteredRequest(), 38));
	answer("registered", ConfigBroadcastRegisteredReply(true, 39));
	each("ready", [](int size) {
		return awaiting(ConfigBroadcastReadyRequest(40, snapshot(size, 3), 41, 42), 43);
	});
	answer("readied", ConfigBroadcastReadyReply());
}

}

void configuration() {
	transactions();
	following();
	broadcasting();
}
