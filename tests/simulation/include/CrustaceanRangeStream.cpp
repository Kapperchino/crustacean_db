#include "CrustaceanRangeStream.h"

namespace {

struct CrustaceanStreamParcel {
	int32_t fromStart, toEnd, hasBoundary;
	CrustaceanKey boundary;
};

BinaryWriter streamWriter() {
	return BinaryWriter(AssumeVersion(defaultProtocolVersion));
}

Value shardWire(const KeyRange& shard) {
	BinaryWriter writer = streamWriter();
	writer << shard.begin << shard.end;
	return writer.toValue();
}

Value shardsWire(const std::vector<KeyRange>& shards) {
	BinaryWriter writer = streamWriter();
	writer << int32_t(shards.size());
	for (const auto& shard : shards) {
		writer << shard.begin << shard.end;
	}
	return writer.toValue();
}

Value pointsWire(const Standalone<VectorRef<KeyRef>>& points) {
	BinaryWriter writer = streamWriter();
	writer << int32_t(points.size());
	for (const auto& point : points) {
		writer << point;
	}
	return writer.toValue();
}

int64_t addressOf(CrustaceanFragmentDesk* const& fragment) {
	return reinterpret_cast<int64_t>(fragment);
}

KeyRangeRef toKeys(CrustaceanKey begin, CrustaceanKey end) {
	return KeyRangeRef(toRef(begin), toRef(end));
}

} // namespace

extern "C" {
uint64_t crustacean_range_stream_range(CrustaceanStreamDesk*, int32_t reverse, CrustaceanCompletion);

void crustacean_fragment_drop(CrustaceanFragmentDesk* fragment) {
	delete fragment;
}
CrustaceanOperation* crustacean_fragment_locate(CrustaceanFragmentDesk* fragment,
                                                CrustaceanKey begin,
                                                CrustaceanKey end) {
	return toOperation(map(fragment->locate(toKeys(begin, end)), &shardsWire));
}
CrustaceanOutcome crustacean_fragment_prepare(CrustaceanFragmentDesk* fragment,
                                              size_t shard,
                                              CrustaceanKey begin,
                                              CrustaceanKey end) {
	return attempted([&] { fragment->prepare(shard, toKeys(begin, end)); });
}
void crustacean_fragment_begin(CrustaceanFragmentDesk* fragment) {
	fragment->begin();
}
void crustacean_fragment_replicas(CrustaceanFragmentDesk* fragment, CrustaceanCollector<int32_t> failed) {
	for (int32_t replica : fragment->failedReplicas()) {
		failed(replica);
	}
}
CrustaceanOperation* crustacean_fragment_await_replica(CrustaceanFragmentDesk* fragment) {
	return toOperation(fragment->awaitReplica());
}
CrustaceanOperation* crustacean_fragment_replaced(CrustaceanFragmentDesk* fragment) {
	return toOperation(fragment->replaced());
}
void crustacean_fragment_open(CrustaceanFragmentDesk* fragment, size_t replica) {
	fragment->open(replica);
}
CrustaceanOperation* crustacean_fragment_drained(CrustaceanFragmentDesk* fragment) {
	return toOperation(fragment->drained());
}
CrustaceanOperation* crustacean_fragment_next(CrustaceanFragmentDesk* fragment) {
	return fragment->next();
}
void crustacean_fragment_count_reply(CrustaceanFragmentDesk* fragment) {
	fragment->countReply();
}
void crustacean_fragment_accept(CrustaceanFragmentDesk* fragment,
                                int32_t ended,
                                CrustaceanCollector<CrustaceanKey> portion) {
	const RangeResult& output = fragment->accept(ended);
	BinaryWriter writer = streamWriter();
	writer << int32_t(output.size()) << (output.empty() ? KeyRef() : output.back().key) << output.more;
	const Value told = writer.toValue();
	portion(toCrustacean(told));
}
void crustacean_fragment_send(CrustaceanFragmentDesk* fragment, CrustaceanStreamParcel parcel) {
	RangeResult& output = fragment->accepted();
	output.more = true;
	output.readToBegin = parcel.fromStart;
	output.readThroughEnd = parcel.toEnd;
	if (parcel.hasBoundary) {
		output.setReadThrough(KeyRef(output.arena(), toRef(parcel.boundary)));
	}
	fragment->send();
}
void crustacean_fragment_finish(CrustaceanFragmentDesk* fragment) {
	fragment->finish();
}
void crustacean_fragment_fail(CrustaceanFragmentDesk* fragment, CrustaceanOutcome fault) {
	fragment->fail(toError(fault));
}
void crustacean_fragment_tell_twin(CrustaceanFragmentDesk* fragment, CrustaceanOutcome fault) {
	fragment->tellTwin(toError(fault));
}
void crustacean_fragment_forget(CrustaceanFragmentDesk* fragment, CrustaceanKey begin, CrustaceanKey end) {
	fragment->forget(toKeys(begin, end));
}
CrustaceanOperation* crustacean_fragment_wait_out(CrustaceanFragmentDesk* fragment) {
	return toOperation(fragment->waitOut());
}

void crustacean_range_stream_drop(CrustaceanStreamDesk* stream) {
	delete stream;
}
CrustaceanOperation* crustacean_range_stream_start(CrustaceanStreamDesk* stream) {
	return toOperation(stream->start());
}
CrustaceanOperation* crustacean_range_stream_resolve(CrustaceanStreamDesk* stream, int32_t end) {
	return toOperation(end ? stream->resolveEnd() : stream->resolveBegin());
}
void crustacean_range_stream_claim(CrustaceanStreamDesk* stream, CrustaceanKey begin, CrustaceanKey end) {
	stream->claim(toRef(begin), toRef(end));
}
CrustaceanOperation* crustacean_range_stream_locate(CrustaceanStreamDesk* stream, CrustaceanKey key) {
	return toOperation(map(stream->locate(toRef(key)), &shardWire));
}
CrustaceanOperation* crustacean_range_stream_split(CrustaceanStreamDesk* stream, CrustaceanKey begin, CrustaceanKey end) {
	return toOperation(map(stream->split(toKeys(begin, end)), &pointsWire));
}
CrustaceanOperation* crustacean_range_stream_fragment(CrustaceanStreamDesk* stream) {
	return toOperation(map(stream->fragment(), &addressOf));
}
CrustaceanOperation* crustacean_range_stream_finish(CrustaceanStreamDesk* stream) {
	return toOperation(stream->finish());
}
}

Future<Void> crustaceanStreamRange(CrustaceanStreamDesk* stream, Reverse reverse) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_range_stream_range(stream, reverse, completion); });
}
