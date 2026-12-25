#pragma once
#include "CrustaceanFlow.h"

class CrustaceanCheckpointSampling : NonCopyable {
public:
	CrustaceanCheckpointSampling(StorageServer* data, CheckpointMetaData const& metaData, std::string const& file)
	  : data(data), metaData(metaData), file(file) {}

	StorageServer* const data;
	CheckpointMetaData metaData;
	const std::string file;
	std::unique_ptr<IRocksDBSstFileWriter> writer;
	int64_t queries = 0;
	int64_t sampledKeys = 0;
	Key begin;
	Key end;
	RangeResult rows;
};

extern "C" {
void crustacean_storage_checkpoint_sampling_drop(CrustaceanCheckpointSampling* self) {
	delete self;
}
uint32_t crustacean_storage_checkpoint_sampling_retries(CrustaceanCheckpointSampling*) {
	return std::max(SERVER_KNOBS->ROCKSDB_CREATE_BYTES_SAMPLE_FILE_RETRY_MAX, 0);
}
void crustacean_storage_checkpoint_sampling_announce(CrustaceanCheckpointSampling* self) {
	TraceEvent(SevDebug, "CheckpointbytesSampleBegin", self->data->thisServerID)
	    .detail("Checkpoint", self->metaData.toString());
}
CrustaceanOutcome crustacean_storage_checkpoint_sampling_open(CrustaceanCheckpointSampling* self) {
	CrustaceanOutcome outcome = attempted([&] {
		ASSERT(directoryExists(parentDirectory(self->file)));
		if (fileExists(abspath(self->file))) {
			deleteFile(abspath(self->file));
		}
		self->writer = newRocksDBSstFileWriter();
		self->writer->open(self->file);
		ASSERT(self->metaData.ranges.size() > 0);
		std::sort(self->metaData.ranges.begin(), self->metaData.ranges.end(), [](KeyRange a, KeyRange b) {
			return a.begin < b.begin;
		});
		self->queries = 0;
		self->sampledKeys = 0;
	});
	outcome.value = self->metaData.ranges.size();
	return outcome;
}
void crustacean_storage_checkpoint_sampling_select(CrustaceanCheckpointSampling* self, size_t index) {
	const KeyRange range = self->metaData.ranges[index];
	self->begin = range.begin.withPrefix(persistByteSampleKeys.begin);
	self->end = range.end.withPrefix(persistByteSampleKeys.begin);
}
CrustaceanOperation* crustacean_storage_checkpoint_sampling_read(CrustaceanCheckpointSampling* self) {
	return awaited(map(guarded([&] {
		                   return self->data->storage.readRange(KeyRangeRef(self->begin, self->end),
		                                                        SERVER_KNOBS->STORAGE_LIMIT_BYTES,
		                                                        SERVER_KNOBS->STORAGE_LIMIT_BYTES);
	                   }),
	                   [self](RangeResult const& rows) {
		                   self->rows = rows;
		                   return Void();
	                   }));
}
CrustaceanOutcome crustacean_storage_checkpoint_sampling_write(CrustaceanCheckpointSampling* self) {
	CrustaceanOutcome outcome = attempted([&] {
		const RangeResult& rows = self->rows;
		++self->queries;
		for (int i = 0; i < rows.size(); ++i) {
			ASSERT(!rows[i].key.empty() && !rows[i].value.empty());
			TraceEvent(SevDebug, "CheckpointbytesSampleKey", self->data->thisServerID)
			    .detail("Checkpoint", self->metaData.toString())
			    .detail("SampleKey", rows[i].key.removePrefix(persistByteSampleKeys.begin))
			    .detail("Size", BinaryReader::fromStringRef<int64_t>(rows[i].value, Unversioned()));
			self->writer->write(rows[i].key, rows[i].value);
			++self->sampledKeys;
		}
		if (rows.more) {
			self->begin = rows.getReadThrough();
			ASSERT(self->begin <= self->end);
		}
	});
	outcome.value = self->rows.more;
	return outcome;
}
CrustaceanOutcome crustacean_storage_checkpoint_sampling_finish(CrustaceanCheckpointSampling* self) {
	bool written = false;
	CrustaceanOutcome outcome = attempted([&] {
		written = self->writer->finish();
		ASSERT(written == (self->sampledKeys > 0));
		TraceEvent(SevDebug, "DumpCheckPointMetaData", self->data->thisServerID)
		    .detail("NumSampledKeys", self->sampledKeys)
		    .detail("NumGetRangeQueries", self->queries)
		    .detail("CheckpointID", self->metaData.checkpointID.toString())
		    .detail("BytesSampleTempFile", written ? self->file : "noFileCreated");
	});
	outcome.value = written;
	return outcome;
}
void crustacean_storage_checkpoint_sampling_report_failure(CrustaceanCheckpointSampling* self,
                                                           CrustaceanOutcome outcome) {
	TraceEvent(SevDebug, "StorageCreateCheckpointMetaDataSstFileDumpedFailure", self->data->thisServerID)
	    .detail("PendingCheckpoint", self->metaData.toString())
	    .detail("Error", toError(outcome).name());
}
uint64_t crustacean_storage_checkpoint_sampling_run(CrustaceanCheckpointSampling*,
                                                    const uint64_t server[2],
                                                    CrustaceanCompletion);
}

Future<bool> createSstFileForCheckpointShardBytesSample(StorageServer* data,
                                                        CheckpointMetaData const& metaData,
                                                        std::string const& file) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<bool>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_checkpoint_sampling_run(
		    new CrustaceanCheckpointSampling(data, metaData, file), server, completion);
	});
}

class CrustaceanCheckpointCreation : NonCopyable {
public:
	CrustaceanCheckpointCreation(StorageServer* data, CheckpointMetaData const& metaData)
	  : data(data), metaData(metaData) {}

	StorageServer* const data;
	const CheckpointMetaData metaData;
	std::string directory;
	std::string sampleFile;
	std::string temporaryFile;
	CheckpointMetaData result;
	bool sampled = false;
	Future<Void> creating;
};

extern "C" {
void crustacean_storage_checkpoint_creation_drop(CrustaceanCheckpointCreation* self) {
	delete self;
}
CrustaceanOutcome crustacean_storage_checkpoint_creation_announce(CrustaceanCheckpointCreation* self) {
	return attempted([&] {
		const CheckpointMetaData& metaData = self->metaData;
		const UID server = self->data->thisServerID;
		TraceEvent(SevDebug, "SSCreateCheckpoint", server).detail("CheckpointMeta", metaData.toString());
		ASSERT(std::find(metaData.src.begin(), metaData.src.end(), server) != metaData.src.end() &&
		       !metaData.ranges.empty());
		self->directory = serverCheckpointDir(self->data->checkpointFolder, metaData.checkpointID);
		self->sampleFile = abspath(joinPath(self->directory, checkpointBytesSampleFileName));
		self->temporaryFile = self->data->folder + checkpointBytesSampleTempFolder + "/" +
		                      metaData.checkpointID.toString() + "_" + checkpointBytesSampleFileName;
	});
}
CrustaceanOutcome crustacean_storage_checkpoint_creation_start(CrustaceanCheckpointCreation* self) {
	return attempted([&] {
		const CheckpointMetaData& metaData = self->metaData;
		const std::string temporaryDirectory = self->data->folder + checkpointBytesSampleTempFolder;
		std::vector<Future<Void>> parts;
		parts.push_back(store(self->result,
		                      self->data->storage.checkpoint(
		                          CheckpointRequest(metaData.version,
		                                            metaData.ranges,
		                                            static_cast<CheckpointFormat>(metaData.format),
		                                            metaData.checkpointID,
		                                            self->directory))));
		if (!directoryExists(abspath(temporaryDirectory))) {
			platform::createDirectory(abspath(temporaryDirectory));
		}
		parts.push_back(store(self->sampled,
		                      createSstFileForCheckpointShardBytesSample(self->data, metaData, self->temporaryFile)));
		self->creating = waitForAll(parts);
	});
}
CrustaceanOperation* crustacean_storage_checkpoint_creation_created(CrustaceanCheckpointCreation* self) {
	return awaited(std::exchange(self->creating, Future<Void>()));
}
CrustaceanOutcome crustacean_storage_checkpoint_creation_register(CrustaceanCheckpointCreation* self) {
	return attempted([&] {
		CheckpointMetaData& result = self->result;
		if (self->sampled) {
			ASSERT(directoryExists(abspath(self->directory)));
			ASSERT(!fileExists(abspath(self->sampleFile)));
			ASSERT(fileExists(abspath(self->temporaryFile)));
			renameFile(abspath(self->temporaryFile), abspath(self->sampleFile));
		}
		result.bytesSampleFile = self->sampled ? self->sampleFile : Optional<std::string>();
		ASSERT(result.src.empty() && result.getState() == CheckpointMetaData::Complete);
		result.src.push_back(self->data->thisServerID);
		result.actionId = self->metaData.actionId;
		result.dir = self->directory;
		self->data->checkpoints[result.checkpointID] = result;
		TraceEvent("StorageCreatedCheckpoint", self->data->thisServerID)
		    .detail("Checkpoint", result.toString())
		    .detail("BytesSampleFile", self->sampled ? self->sampleFile : "noFileCreated");
	});
}
void crustacean_storage_checkpoint_creation_mark_failed(CrustaceanCheckpointCreation* self) {
	self->result = self->metaData;
	self->result.setState(CheckpointMetaData::Fail);
	TraceEvent("StorageCreateCheckpointFailure", self->data->thisServerID)
	    .detail("PendingCheckpoint", self->result.toString());
}
CrustaceanOutcome crustacean_storage_checkpoint_creation_persist(CrustaceanCheckpointCreation* self) {
	return attempted([&] {
		const std::string id = self->result.checkpointID.toString();
		const Key pendingCheckpointKey(persistPendingCheckpointKeys.begin.toString() + id);
		const Key persistCheckpointKey(persistCheckpointKeys.begin.toString() + id);
		self->data->storage.clearRange(singleKeyRange(pendingCheckpointKey));
		self->data->storage.writeKeyValue(KeyValueRef(persistCheckpointKey, checkpointValue(self->result)));
	});
}
CrustaceanOperation* crustacean_storage_checkpoint_creation_committed(CrustaceanCheckpointCreation* self) {
	return awaited(guarded([&] { return self->data->storage.commit(); }));
}
void crustacean_storage_checkpoint_creation_report_persisted(CrustaceanCheckpointCreation* self) {
	TraceEvent("StorageCreateCheckpointPersisted", self->data->thisServerID)
	    .detail("Checkpoint", self->result.toString());
}
void crustacean_storage_checkpoint_creation_discard(CrustaceanCheckpointCreation* self, CrustaceanOutcome outcome) {
	StorageServer* data = self->data;
	TraceEvent(SevWarn, "StorageCreateCheckpointPersistFailure", data->thisServerID)
	    .errorUnsuppressed(toError(outcome))
	    .detail("Checkpoint", self->result.toString());
	data->checkpoints[self->result.checkpointID].setState(CheckpointMetaData::Deleting);
	data->actors.add(deleteCheckpointQ(data, self->metaData.version, self->result));
}
uint64_t crustacean_storage_checkpoint_creation_run(CrustaceanCheckpointCreation*, CrustaceanCompletion);
}

Future<Void> createCheckpoint(StorageServer* data, CheckpointMetaData const& metaData) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_checkpoint_creation_run(new CrustaceanCheckpointCreation(data, metaData), completion);
	});
}
