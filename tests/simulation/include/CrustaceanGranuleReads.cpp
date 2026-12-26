#include "CrustaceanGranuleReads.h"
#include "fdbclient/Knobs.h"

namespace {

struct CrustaceanGranuleKeys {
	CrustaceanKey begin, end;
};

struct CrustaceanGranuleReading {
	CrustaceanGranuleKeys keys;
	int32_t hasVersion;
	int64_t version;
	int32_t summarizes;
	size_t mostChunks, mostGranules;
};

BinaryWriter granuleWriter() {
	return BinaryWriter(AssumeVersion(defaultProtocolVersion));
}

CrustaceanGranuleKeys toGranuleKeys(const KeyRangeRef& keys) {
	return { toCrustacean(keys.begin), toCrustacean(keys.end) };
}

KeyRangeRef fromGranuleKeys(CrustaceanKey begin, CrustaceanKey end) {
	return KeyRangeRef(toRef(begin), toRef(end));
}

Value listWire(const CrustaceanGranuleList& list) {
	BinaryWriter writer = granuleWriter();
	writer << int32_t(list.granules.size());
	for (const auto& granule : list.granules) {
		writer << granule.begin << granule.end;
	}
	writer << list.more;
	return writer.toValue();
}

Value chunksWire(const Standalone<VectorRef<BlobGranuleChunkRef>>& chunks) {
	BinaryWriter writer = granuleWriter();
	writer << int32_t(chunks.size());
	for (const auto& chunk : chunks) {
		writer << chunk.keyRange.begin << chunk.keyRange.end << chunk.tenantPrefix.present();
		if (chunk.tenantPrefix.present()) {
			writer << chunk.tenantPrefix.get();
		}
	}
	return writer.toValue();
}

Standalone<VectorRef<KeyRangeRef>> readRanges(const Value& answer) {
	BinaryReader reader(answer, AssumeVersion(defaultProtocolVersion));
	int32_t count;
	reader >> count;
	Standalone<VectorRef<KeyRangeRef>> ranges;
	for (int i = 0; i < count; i++) {
		KeyRef begin, end;
		reader >> begin >> end;
		ranges.push_back_deep(ranges.arena(), KeyRangeRef(begin, end));
	}
	return ranges;
}

CrustaceanOperation* perhaps(const Optional<Future<Void>>& ready) {
	return ready.present() ? toOperation(ready.get()) : nullptr;
}

} // namespace

extern "C" {
uint64_t crustacean_granules_list(CrustaceanDirectoryDesk*,
                                  CrustaceanGranuleKeys,
                                  CrustaceanGranuleListing,
                                  CrustaceanCompletion);
uint64_t crustacean_granules_ranges(CrustaceanListerDesk*, CrustaceanGranuleKeys, int32_t limit, CrustaceanCompletion);
uint64_t crustacean_granules_read(CrustaceanReaderDesk*, CrustaceanGranuleReading, CrustaceanCompletion);

void crustacean_directory_drop(CrustaceanDirectoryDesk* desk) {
	delete desk;
}
void crustacean_directory_count_request(CrustaceanDirectoryDesk* desk) {
	desk->countRequest();
}
void crustacean_directory_count_answer(CrustaceanDirectoryDesk* desk) {
	desk->countAnswer();
}
CrustaceanOperation* crustacean_directory_changed(CrustaceanDirectoryDesk* desk) {
	return toOperation(desk->proxiesChanged());
}
CrustaceanOperation* crustacean_directory_ask(CrustaceanDirectoryDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_directory_listed(CrustaceanDirectoryDesk* desk, CrustaceanCollector<CrustaceanKey> listed) {
	const Value told = listWire(desk->listed());
	listed(toCrustacean(told));
}
void crustacean_directory_keep(CrustaceanDirectoryDesk* desk, size_t granule, CrustaceanKey begin, CrustaceanKey end) {
	desk->keep(granule, fromGranuleKeys(begin, end));
}

void crustacean_lister_drop(CrustaceanListerDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_lister_tenant_ready(CrustaceanListerDesk* desk) {
	return perhaps(desk->tenantReady());
}
CrustaceanOperation* crustacean_lister_locate(CrustaceanListerDesk* desk,
                                              CrustaceanKey begin,
                                              CrustaceanKey end,
                                              int32_t limit) {
	return toOperation(map(desk->locate(fromGranuleKeys(begin, end), limit), &listWire));
}

void crustacean_reader_drop(CrustaceanReaderDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_reader_version(CrustaceanReaderDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_reader_adopt_version(CrustaceanReaderDesk* desk, int64_t version) {
	desk->adoptVersion(version);
}
CrustaceanOperation* crustacean_reader_tenant_ready(CrustaceanReaderDesk* desk) {
	return perhaps(desk->tenantReady());
}
void crustacean_reader_tenant_prefix(CrustaceanReaderDesk* desk, CrustaceanCollector<CrustaceanKey> prefix) {
	const Optional<Key> known = desk->tenantPrefix();
	if (known.present()) {
		prefix(toCrustacean(known.get()));
	}
}
CrustaceanOperation* crustacean_reader_locate(CrustaceanReaderDesk* desk) {
	return toOperation(map(desk->locate(), &listWire));
}
void crustacean_reader_refuse_mapping(CrustaceanReaderDesk* desk) {
	desk->refuseMapping();
}
CrustaceanOutcome crustacean_reader_select_worker(CrustaceanReaderDesk* desk, size_t granule) {
	return attempted([&] { desk->selectWorker(granule); });
}
int32_t crustacean_reader_calm(CrustaceanReaderDesk* desk) {
	return desk->isCalm();
}
size_t crustacean_reader_count_workers(CrustaceanReaderDesk* desk) {
	return desk->countWorkers();
}
void crustacean_reader_mistake_worker(CrustaceanReaderDesk* desk, size_t worker) {
	desk->mistakeWorker(worker);
}
CrustaceanOperation* crustacean_reader_ask(CrustaceanReaderDesk* desk, CrustaceanKey begin, CrustaceanKey end) {
	return toOperation(map(desk->ask(fromGranuleKeys(begin, end)), &chunksWire));
}
CrustaceanOperation* crustacean_reader_worker_failed(CrustaceanReaderDesk* desk) {
	return toOperation(desk->workerFailed());
}
void crustacean_reader_gather(CrustaceanReaderDesk* desk, size_t chunk, size_t superseded) {
	desk->gather(chunk, superseded);
}
void crustacean_reader_conclude(CrustaceanReaderDesk* desk, double elapsed) {
	desk->conclude(elapsed);
}
}

Future<Void> crustaceanListGranules(CrustaceanDirectoryDesk* desk, const KeyRange& keys, CrustaceanGranuleListing listing) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_granules_list(desk, toGranuleKeys(keys), listing, completion);
	});
}

Future<Standalone<VectorRef<KeyRangeRef>>> crustaceanGranuleRanges(CrustaceanListerDesk* desk,
                                                                  const KeyRange& keys,
                                                                  int limit) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_granules_ranges(desk, toGranuleKeys(keys), limit, completion);
	           }),
	           &readRanges);
}

Future<Void> crustaceanReadGranules(CrustaceanReaderDesk* desk, const CrustaceanGranuleRequest& request) {
	CrustaceanGranuleReading reading{ toGranuleKeys(request.keys),
		                              request.version.present(),
		                              request.version.orDefault(invalidVersion),
		                              request.mostSummaries.present(),
		                              size_t(request.mostSummaries.orDefault(0)),
		                              size_t(CLIENT_KNOBS->BG_TOO_MANY_GRANULES) };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_granules_read(desk, reading, completion); });
}
