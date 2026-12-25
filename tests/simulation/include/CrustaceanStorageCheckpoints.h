#pragma once
#include "CrustaceanFlow.h"

class CrustaceanCheckpointInquiry : NonCopyable {
public:
	CrustaceanCheckpointInquiry(StorageServer* data, GetCheckpointRequest const& request)
	  : data(data), request(request) {}

	StorageServer* const data;
	GetCheckpointRequest request;
};

extern "C" {
void crustacean_storage_checkpoint_inquiry_drop(CrustaceanCheckpointInquiry* self) {
	delete self;
}
int64_t crustacean_storage_checkpoint_inquiry_version(CrustaceanCheckpointInquiry* self) {
	return self->request.version;
}
CrustaceanOperation* crustacean_storage_checkpoint_inquiry_made_durable(CrustaceanCheckpointInquiry* self,
                                                                        int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
CrustaceanOutcome crustacean_storage_checkpoint_inquiry_report(CrustaceanCheckpointInquiry* self) {
	return attempted([&] {
		TraceEvent(SevDebug, "ServeGetCheckpointVersionSatisfied", self->data->thisServerID)
		    .detail("Version", self->request.version)
		    .detail("Ranges", describe(self->request.ranges))
		    .detail("Format", static_cast<int>(self->request.format));
		ASSERT(self->request.ranges.size() == 1);
	});
}
CrustaceanOutcome crustacean_storage_checkpoint_inquiry_check(CrustaceanCheckpointInquiry* self) {
	return self->data->isReadable(self->request.ranges.front()) ? CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 }
	                                                            : failed(wrong_shard_server());
}
uint32_t crustacean_storage_checkpoint_inquiry_answer(CrustaceanCheckpointInquiry* self) {
	const GetCheckpointRequest& request = self->request;
	const auto& checkpoints = self->data->checkpoints;
	const auto found = std::find_if(checkpoints.begin(), checkpoints.end(), [&](auto const& entry) {
		const CheckpointMetaData& md = entry.second;
		return md.version == request.version && md.format == request.format && request.actionId == md.actionId &&
		       md.hasRanges(request.ranges) && md.getState() == CheckpointMetaData::Complete;
	});
	if (found != checkpoints.end()) {
		request.reply.send(found->second);
		TraceEvent(SevDebug, "ServeGetCheckpointEnd", self->data->thisServerID)
		    .detail("Checkpoint", found->second.toString());
	}
	return found != checkpoints.end();
}
void crustacean_storage_checkpoint_inquiry_fail(CrustaceanCheckpointInquiry* self, CrustaceanOutcome outcome) {
	self->request.reply.sendError(toError(outcome));
}
uint64_t crustacean_storage_checkpoint_inquiry_run(CrustaceanCheckpointInquiry*, CrustaceanCompletion);
}

Future<Void> getCheckpointQ(StorageServer* data, GetCheckpointRequest const& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_checkpoint_inquiry_run(new CrustaceanCheckpointInquiry(data, request), completion);
	});
}

class CrustaceanCheckpointDeletion : NonCopyable {
public:
	CrustaceanCheckpointDeletion(StorageServer* data, Version version, CheckpointMetaData const& checkpoint)
	  : data(data), version(version), checkpoint(checkpoint) {}

	StorageServer* const data;
	const Version version;
	const CheckpointMetaData checkpoint;
};

extern "C" {
void crustacean_storage_checkpoint_deletion_drop(CrustaceanCheckpointDeletion* self) {
	delete self;
}
int64_t crustacean_storage_checkpoint_deletion_version(CrustaceanCheckpointDeletion* self) {
	return self->version;
}
CrustaceanOperation* crustacean_storage_checkpoint_deletion_made_durable(CrustaceanCheckpointDeletion* self,
                                                                         int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
void crustacean_storage_checkpoint_deletion_announce(CrustaceanCheckpointDeletion* self) {
	TraceEvent(SevInfo, "DeleteCheckpointBegin", self->data->thisServerID)
	    .detail("Checkpoint", self->checkpoint.toString());
	self->data->checkpoints.erase(self->checkpoint.checkpointID);
}
CrustaceanOperation* crustacean_storage_checkpoint_deletion_delete(CrustaceanCheckpointDeletion* self) {
	return awaited(deleteCheckpoint(self->checkpoint));
}
void crustacean_storage_checkpoint_deletion_forget(CrustaceanCheckpointDeletion* self) {
	StorageServer* data = self->data;
	const std::string id = self->checkpoint.checkpointID.toString();
	const Key persistCheckpointKey(persistCheckpointKeys.begin.toString() + id);
	const Key pendingCheckpointKey(persistPendingCheckpointKeys.begin.toString() + id);
	auto&& log = data->addVersionToMutationLog(data->data().getLatestVersion());
	data->addMutationToMutationLog(
	    log, MutationRef(MutationRef::ClearRange, pendingCheckpointKey, keyAfter(pendingCheckpointKey)));
	data->addMutationToMutationLog(
	    log, MutationRef(MutationRef::ClearRange, persistCheckpointKey, keyAfter(persistCheckpointKey)));
	TraceEvent(SevInfo, "DeleteCheckpointEnd", data->thisServerID).detail("Checkpoint", self->checkpoint.toString());
}
uint64_t crustacean_storage_checkpoint_deletion_run(CrustaceanCheckpointDeletion*,
                                                    const uint64_t server[2],
                                                    CrustaceanCompletion);
}

Future<Void> deleteCheckpointQ(StorageServer* data, Version version, CheckpointMetaData const& checkpoint) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_checkpoint_deletion_run(
		    new CrustaceanCheckpointDeletion(data, version, checkpoint), server, completion);
	});
}

class CrustaceanCheckpointTransfer : NonCopyable {
public:
	explicit CrustaceanCheckpointTransfer(StorageServer* data) : data(data) {}
	virtual ~CrustaceanCheckpointTransfer() = default;

	virtual uint32_t content() const = 0;
	virtual CrustaceanOperation* takeSlot() = 0;
	virtual void holdSlot() = 0;
	virtual bool find() = 0;
	virtual Future<Void> open() = 0;
	virtual void start() = 0;
	virtual Future<Void> next() = 0;
	virtual Future<Void> hasRoom() = 0;
	virtual void send() = 0;
	virtual void reportEnd(Error const& error) = 0;
	virtual void reportFailure(Error const& error) = 0;
	virtual CrustaceanOperation* close() = 0;

protected:
	StorageServer* const data;
	ICheckpointReader* reader = nullptr;
};

class CrustaceanCheckpointFiles final : public CrustaceanCheckpointTransfer {
public:
	CrustaceanCheckpointFiles(StorageServer* data, FetchCheckpointRequest const& request)
	  : CrustaceanCheckpointTransfer(data), request(request) {}

	uint32_t content() const override { return 0; }
	CrustaceanOperation* takeSlot() override { return nullptr; }
	void holdSlot() override {}
	bool find() override {
		TraceEvent("ServeFetchCheckpointBegin", data->thisServerID)
		    .detail("CheckpointID", request.checkpointID)
		    .detail("Token", request.token);
		request.reply.setByteLimit(SERVER_KNOBS->CHECKPOINT_TRANSFER_BLOCK_BYTES);
		const bool found = data->checkpoints.contains(request.checkpointID);
		if (!found) {
			request.reply.sendError(checkpoint_not_found());
			TraceEvent("ServeFetchCheckpointNotFound", data->thisServerID)
			    .detail("CheckpointID", request.checkpointID);
		}
		return found;
	}
	Future<Void> open() override {
		reader = newCheckpointReader(data->checkpoints.find(request.checkpointID)->second,
		                             CheckpointAsKeyValues::False,
		                             deterministicRandom()->randomUniqueID());
		return reader->init(request.token);
	}
	void start() override {}
	Future<Void> next() override {
		return map(reader->nextChunk(CLIENT_KNOBS->REPLY_BYTE_LIMIT), [this](Standalone<StringRef> const& chunk) {
			part = chunk;
			return Void();
		});
	}
	Future<Void> hasRoom() override { return request.reply.onReady(); }
	void send() override {
		FetchCheckpointReply reply(request.token);
		reply.data = part;
		request.reply.send(reply);
		totalSize += part.size();
	}
	void reportEnd(Error const& error) override {
		request.reply.sendError(error);
		TraceEvent("ServeFetchCheckpointEnd", data->thisServerID)
		    .error(error)
		    .detail("CheckpointID", request.checkpointID)
		    .detail("TotalSize", totalSize)
		    .detail("Token", request.token);
	}
	void reportFailure(Error const& error) override {
		TraceEvent(SevWarnAlways, "ServerFetchCheckpointFailure")
		    .errorUnsuppressed(error)
		    .detail("CheckpointID", request.checkpointID)
		    .detail("Token", request.token);
		if (canReplyWith(error)) {
			request.reply.sendError(error);
		}
	}
	CrustaceanOperation* close() override { return reader ? awaited(reader->close()) : nullptr; }

private:
	FetchCheckpointRequest request;
	Standalone<StringRef> part;
	int64_t totalSize = 0;
};

class CrustaceanCheckpointRows final : public CrustaceanCheckpointTransfer {
public:
	CrustaceanCheckpointRows(StorageServer* data, FetchCheckpointKeyValuesRequest const& request)
	  : CrustaceanCheckpointTransfer(data), request(request) {}

	uint32_t content() const override { return 1; }
	CrustaceanOperation* takeSlot() override {
		return awaited(data->serveFetchCheckpointParallelismLock.take(TaskPriority::DefaultYield));
	}
	void holdSlot() override { holder = FlowLock::Releaser(data->serveFetchCheckpointParallelismLock); }
	bool find() override {
		TraceEvent("ServeFetchCheckpointKeyValuesBegin", data->thisServerID)
		    .detail("CheckpointID", request.checkpointID)
		    .detail("Range", request.range);
		request.reply.setByteLimit(SERVER_KNOBS->CHECKPOINT_TRANSFER_BLOCK_BYTES);
		const auto found = data->checkpoints.find(request.checkpointID);
		if (found == data->checkpoints.end()) {
			request.reply.sendError(checkpoint_not_found());
			TraceEvent("ServeFetchCheckpointNotFound", data->thisServerID)
			    .detail("CheckpointID", request.checkpointID);
			return false;
		}
		const auto live = data->liveCheckpointReaders.find(request.checkpointID);
		if (live != data->liveCheckpointReaders.end()) {
			reader = live->second;
		} else {
			reader = newCheckpointReader(
			    found->second, CheckpointAsKeyValues::True, deterministicRandom()->randomUniqueID());
			data->liveCheckpointReaders[request.checkpointID] = reader;
		}
		return true;
	}
	Future<Void> open() override { return reader->init(BinaryWriter::toValue(request.range, IncludeVersion())); }
	void start() override { iterator = reader->getIterator(request.range); }
	Future<Void> next() override {
		return map(iterator->nextBatch(CLIENT_KNOBS->REPLY_BYTE_LIMIT, CLIENT_KNOBS->REPLY_BYTE_LIMIT),
		           [this](RangeResult const& batch) {
			           rows = batch;
			           report();
			           return Void();
		           });
	}
	Future<Void> hasRoom() override { return request.reply.onReady(); }
	void send() override {
		FetchCheckpointKeyValuesStreamReply reply;
		reply.arena.dependsOn(rows.arena());
		for (int i = 0; i < rows.size(); ++i) {
			reply.data.push_back(reply.arena, rows[i]);
		}
		request.reply.send(reply);
	}
	void reportEnd(Error const& error) override {
		request.reply.sendError(error);
		TraceEvent(SevInfo, "ServeFetchCheckpointKeyValuesEnd", data->thisServerID)
		    .error(error)
		    .detail("CheckpointID", request.checkpointID)
		    .detail("Range", request.range);
	}
	void reportFailure(Error const& error) override {
		TraceEvent(SevWarnAlways, "ServerFetchCheckpointKeyValuesFailure")
		    .errorUnsuppressed(error)
		    .detail("CheckpointID", request.checkpointID)
		    .detail("Range", request.range);
		if (canReplyWith(error)) {
			request.reply.sendError(error);
		}
	}
	CrustaceanOperation* close() override {
		iterator.reset();
		if (reader->inUse()) {
			return nullptr;
		}
		data->liveCheckpointReaders.erase(request.checkpointID);
		return awaited(reader->close());
	}

private:
	void report() const {
		if (!rows.empty()) {
			TraceEvent(SevDebug, "FetchCheckpontKeyValuesReadRange", data->thisServerID)
			    .detail("CheckpointID", request.checkpointID)
			    .detail("FirstReturnedKey", rows.front().key)
			    .detail("LastReturnedKey", rows.back().key)
			    .detail("Size", rows.size());
		} else {
			TraceEvent(SevInfo, "FetchCheckpontKeyValuesEmptyRange", data->thisServerID)
			    .detail("CheckpointID", request.checkpointID);
		}
	}

	FetchCheckpointKeyValuesRequest request;
	FlowLock::Releaser holder;
	std::unique_ptr<ICheckpointIterator> iterator;
	RangeResult rows;
};

extern "C" {
void crustacean_storage_checkpoint_transfer_drop(CrustaceanCheckpointTransfer* self) {
	delete self;
}
uint32_t crustacean_storage_checkpoint_transfer_content(CrustaceanCheckpointTransfer* self) {
	return self->content();
}
CrustaceanOperation* crustacean_storage_checkpoint_transfer_take_slot(CrustaceanCheckpointTransfer* self) {
	return self->takeSlot();
}
void crustacean_storage_checkpoint_transfer_hold_slot(CrustaceanCheckpointTransfer* self) {
	self->holdSlot();
}
CrustaceanOutcome crustacean_storage_checkpoint_transfer_find(CrustaceanCheckpointTransfer* self) {
	bool found = false;
	CrustaceanOutcome outcome = attempted([&] { found = self->find(); });
	outcome.value = found;
	return outcome;
}
CrustaceanOperation* crustacean_storage_checkpoint_transfer_open(CrustaceanCheckpointTransfer* self) {
	return awaited(guarded([&] { return self->open(); }));
}
CrustaceanOutcome crustacean_storage_checkpoint_transfer_start(CrustaceanCheckpointTransfer* self) {
	return attempted([&] { self->start(); });
}
CrustaceanOperation* crustacean_storage_checkpoint_transfer_next(CrustaceanCheckpointTransfer* self) {
	return awaited(guarded([&] { return self->next(); }));
}
CrustaceanOperation* crustacean_storage_checkpoint_transfer_has_room(CrustaceanCheckpointTransfer* self) {
	return awaited(guarded([&] { return self->hasRoom(); }));
}
CrustaceanOutcome crustacean_storage_checkpoint_transfer_send(CrustaceanCheckpointTransfer* self) {
	return attempted([&] { self->send(); });
}
void crustacean_storage_checkpoint_transfer_report_end(CrustaceanCheckpointTransfer* self, CrustaceanOutcome outcome) {
	self->reportEnd(toError(outcome));
}
void crustacean_storage_checkpoint_transfer_report_failure(CrustaceanCheckpointTransfer* self,
                                                           CrustaceanOutcome outcome) {
	self->reportFailure(toError(outcome));
}
CrustaceanOperation* crustacean_storage_checkpoint_transfer_close(CrustaceanCheckpointTransfer* self) {
	return self->close();
}
uint64_t crustacean_storage_checkpoint_transfer_run(CrustaceanCheckpointTransfer*, CrustaceanCompletion);
}

Future<Void> fetchCheckpointQ(StorageServer* data, FetchCheckpointRequest const& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_checkpoint_transfer_run(new CrustaceanCheckpointFiles(data, request), completion);
	});
}

Future<Void> fetchCheckpointKeyValuesQ(StorageServer* data, FetchCheckpointKeyValuesRequest const& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_checkpoint_transfer_run(new CrustaceanCheckpointRows(data, request), completion);
	});
}
