#include "CrustaceanMetadata.h"
#include "CrustaceanMemoryStore.h"
#include "fdbclient/Tenant.h"
#include "fdbserver/LogProtocolMessage.h"
#include "fdbclient/MetaclusterRegistration.h"

struct CrustaceanContact : ReferenceCounted<CrustaceanContact> {
	const StorageServerInterface interf;

	explicit CrustaceanContact(StorageServerInterface interf) : interf(interf) {}
};

void CrustaceanOutbox::address(CrustaceanProxyTags tags) const {
	std::vector<Tag> audience;
	std::transform(tags.first, tags.first + tags.count, std::back_inserter(audience), toTag);
	messages.addTags(audience);
}

MutationRef CrustaceanOutbox::privatized(MutationRef::Type type, StringRef first, StringRef second) const {
	MutationRef mutation(type, first, second);
	mutation.clearChecksumAndAccumulativeIndex();
	mutation.setAccumulativeChecksumIndex(checksumIndex);
	return mutation;
}

void CrustaceanOutbox::notify(const CrustaceanNotice& notice, CrustaceanProxyTags tags, const MutationRef& mutation) const {
	auto describe = [&](TraceEvent&& event) {
		UID server = toUid(notice.server);
		event.detail("Original", mutations[notice.position])
		    .detail("Privatized", mutation)
		    .detail("Server", server)
		    .detail("TagKey", serverTagKeyFor(server))
		    .detail("Tag", toTag(*tags.first).toString());
		if (notice.form == CrustaceanNoticeForm::Checkpoint) {
			event.detail("Checkpoint", toRef(notice.checkpoint));
		}
	};
	switch (notice.form) {
	case CrustaceanNoticeForm::Silent:
		break;
	case CrustaceanNoticeForm::Privatized:
		TraceEvent(SevDebug, notice.event, id).detail("M", mutation);
		break;
	case CrustaceanNoticeForm::ServerKeys:
		describe(TraceEvent(SevDebug, "SendingPrivateMutation", id));
		break;
	case CrustaceanNoticeForm::Checkpoint:
		describe(TraceEvent("SendingPrivateMutationCheckpoint", id));
		break;
	}
}

void CrustaceanOutbox::send(const CrustaceanNotice& notice, CrustaceanProxyTags tags, const MutationRef& mutation) const {
	notify(notice, tags, mutation);
	write(tags, mutation);
}

void CrustaceanOutbox::write(CrustaceanProxyTags tags, const MutationRef& mutation) const {
	address(tags);
	if (mode.isEncryptionEnabled()) {
		ASSERT(ciphers != nullptr);
		Arena arena;
		messages.writeTypedMessage(mutation.encryptMetadata(*ciphers, arena, BlobCipherMetrics::TLOG));
	} else {
		messages.writeTypedMessage(mutation);
	}
}

template <class Work>
static int32_t codeOf(Work&& work) {
	int32_t code = error_code_success;
	try {
		work();
	} catch (Error& e) {
		code = e.code();
	} catch (...) {
		code = error_code_unknown_error;
	}
	return code;
}

static void collectTenant(const TenantMapEntryTxnStateStore& entry,
                          StringRef stored,
                          CrustaceanCollector<CrustaceanTenant> tenant) {
	tenant({ entry.id,
	         toCrustacean(entry.tenantName),
	         toCrustacean(stored),
	         entry.tenantLockState != TenantAPI::TenantLockState::UNLOCKED });
}

static void reportChange(const UID& id, const MutationRef& mutation, const CrustaceanOccurrence& occurrence) {
	switch (occurrence.form) {
	case CrustaceanOccurrenceForm::ClientInfo:
		if (SERVER_KNOBS->WRITE_CLIENT_LATENCY_TRACEEVENT) {
			TraceEvent("ApplyMetaDataMutationCheckClientInfo")
			    .detail("Key", mutation.param1)
			    .detail("ValueSize", mutation.param2.size());
		}
		break;
	case CrustaceanOccurrenceForm::Registration: {
		auto entry = MetaclusterRegistrationEntry::decode(mutation.param2);
		TraceEvent("SetMetaclusterRegistration", id)
		    .detail("ClusterType", entry.clusterType)
		    .detail("MetaclusterID", entry.metaclusterId)
		    .detail("MetaclusterName", entry.metaclusterName)
		    .detail("ClusterID", entry.id)
		    .detail("ClusterName", entry.name);
		break;
	}
	case CrustaceanOccurrenceForm::Restart:
		TraceEvent("MutationRequiresRestart", id).detail("M", mutation);
		break;
	case CrustaceanOccurrenceForm::Overwrite:
		TraceEvent("MutationRequiresRestart", id)
		    .detail("M", mutation)
		    .detail("PrevValue", toRef(occurrence.previous))
		    .detail("ToCommit", occurrence.sent)
		    .detail("InitialCommit", occurrence.recovering);
		break;
	}
}

const StorageServerInterface& contactOf(const CrustaceanContact* contact) {
	return contact->interf;
}

extern "C" {
int32_t crustacean_validates() {
	return EXPENSIVE_VALIDATION;
}
CrustaceanContact* crustacean_contact_blank() {
	return new CrustaceanContact(StorageServerInterface());
}
int32_t crustacean_contact_decode(CrustaceanKey listing, CrustaceanCollector<CrustaceanContact*> contact) {
	return codeOf([&] { contact(new CrustaceanContact(decodeServerListValue(toRef(listing)))); });
}
void crustacean_contact_retain(CrustaceanContact* contact) {
	contact->addref();
}
void crustacean_contact_release(CrustaceanContact* contact) {
	contact->delref();
}
CrustaceanIdentity crustacean_contact_identity(const CrustaceanContact* contact) {
	const Optional<UID>& original = contact->interf.tssPairID;
	return { toCrustacean(contact->interf.id()), toCrustacean(original.orDefault(UID())), original.present() };
}

int32_t crustacean_tenant_decode(CrustaceanKey encoded, CrustaceanCollector<CrustaceanTenant> tenant) {
	return codeOf([&] {
		TenantMapEntryTxnStateStore entry = TenantMapEntry::decode(toRef(encoded)).toTxnStateStoreEntry();
		collectTenant(entry, entry.encode(), tenant);
	});
}
int32_t crustacean_stored_tenant_decode(CrustaceanKey encoded, CrustaceanCollector<CrustaceanTenant> tenant) {
	return codeOf(
	    [&] { collectTenant(TenantMapEntryTxnStateStore::decode(toRef(encoded)), toRef(encoded), tenant); });
}
int32_t crustacean_checkpoint_decode(CrustaceanKey encoded, CrustaceanCollector<CrustaceanCheckpoint> checkpoint) {
	return codeOf([&] {
		CheckpointMetaData decoded = decodeCheckpointValue(toRef(encoded));
		std::string description = decoded.toString();
		std::vector<CrustaceanProxyUid> servers;
		std::transform(decoded.src.begin(), decoded.src.end(), std::back_inserter(servers), [](const UID& id) {
			return toCrustacean(id);
		});
		checkpoint({ { servers.data(), servers.size() }, toCrustacean(StringRef(description)) });
	});
}
int32_t crustacean_report_change(CrustaceanProxyUid id, const MutationRef* mutation, CrustaceanOccurrence occurrence) {
	return codeOf([&] { reportChange(toUid(id), *mutation, occurrence); });
}

void crustacean_outbox_open(CrustaceanOutbox* outbox) {
	outbox->messages.addTransactionInfo(outbox->span);
}
int32_t crustacean_outbox_set(CrustaceanOutbox* outbox,
                              CrustaceanNotice notice,
                              CrustaceanProxyTags tags,
                              CrustaceanAssignment set) {
	return codeOf([&] {
		outbox->send(notice, tags, outbox->privatized(MutationRef::SetValue, toRef(set.key), toRef(set.value)));
	});
}
int32_t crustacean_outbox_clear(CrustaceanOutbox* outbox,
                                CrustaceanNotice notice,
                                CrustaceanProxyTags tags,
                                CrustaceanSpan span) {
	return codeOf([&] {
		outbox->send(notice, tags, outbox->privatized(MutationRef::ClearRange, toRef(span.begin), toRef(span.end)));
	});
}
int32_t crustacean_outbox_cached_range(CrustaceanOutbox* outbox,
                                       CrustaceanProxyTags tags,
                                       CrustaceanAssignment begin,
                                       CrustaceanAssignment end) {
	return codeOf([&] {
		MutationRef first = outbox->privatized(MutationRef::SetValue, toRef(begin.key), toRef(begin.value));
		MutationRef last = outbox->privatized(MutationRef::SetValue, toRef(end.key), toRef(end.value));
		TraceEvent(SevDebug, "SendingPrivatized_CachedKeyRange", outbox->id)
		    .detail("MBegin", first)
		    .detail("MEnd", last);
		outbox->write(tags, first);
		outbox->write(tags, last);
	});
}
int32_t crustacean_outbox_protocol(CrustaceanOutbox* outbox, const char* event, CrustaceanProxyTags tags) {
	return codeOf([&] {
		TraceEvent(SevDebug, event, outbox->id).detail("M", "LogProtocolMessage");
		outbox->address(tags);
		outbox->messages.writeTypedMessage(LogProtocolMessage(), true);
	});
}

int32_t crustacean_placement_assign(CrustaceanPlacement* placement,
                                    CrustaceanKey begin,
                                    CrustaceanUids sources,
                                    CrustaceanUids destinations) {
	return codeOf([&] {
		ServerCacheInfo info;
		auto require = [&](CrustaceanUids ids, std::vector<Reference<StorageInfo>>& servers) {
			for (const CrustaceanProxyUid* id = ids.first; id != ids.first + ids.count; ++id) {
				servers.push_back(getStorageInfo(toUid(*id), placement->servers, placement->store));
				ASSERT(!servers.back()->interf.isTss());
				ASSERT(servers.back()->tag != invalidTag);
				info.tags.push_back(servers.back()->tag);
			}
		};
		require(sources, info.src_info);
		require(destinations, info.dest_info);
		uniquify(info.tags);
		KeyRef first = toRef(begin);
		placement->shards.insert(KeyRangeRef(first, placement->shards.rangeContaining(first).end()), info);
	});
}
void crustacean_placement_merge(CrustaceanPlacement* placement, CrustaceanSpan span) {
	KeyRangeRef range = toRef(span);
	placement->shards.insert(range,
	                         range.begin.empty() ? ServerCacheInfo()
	                                             : placement->shards.rangeContainingKeyBefore(range.begin).value());
}
void crustacean_placement_tags(CrustaceanPlacement* placement,
                               CrustaceanSpan span,
                               CrustaceanCollector<CrustaceanProxyTag> tags) {
	for (auto shard : placement->shards.intersectingRanges(toRef(span))) {
		shard.value().populateTags();
		for (const Tag& tag : shard.value().tags) {
			tags(toCrustacean(tag));
		}
	}
}
int32_t crustacean_placement_retag(CrustaceanPlacement* placement, CrustaceanProxyUid server, CrustaceanProxyTags tag) {
	return codeOf([&] {
		auto [known, added] = placement->servers->try_emplace(toUid(server));
		if (added) {
			known->second = makeReference<StorageInfo>();
			Optional<Value> listing = placement->store->readValue(serverListKeyFor(toUid(server))).get();
			if (listing.present()) {
				known->second->interf = decodeServerListValue(listing.get());
			}
		} else {
			for (auto shard : placement->shards.ranges()) {
				shard.value().tags.clear();
			}
		}
		known->second->tag = toTag(*tag.first);
	});
}
int32_t crustacean_placement_relist(CrustaceanPlacement* placement, CrustaceanProxyUid server, CrustaceanKey listing) {
	return codeOf([&] {
		StorageServerInterface interf = decodeServerListValue(toRef(listing));
		auto [known, added] = placement->servers->try_emplace(toUid(server));
		if (added) {
			known->second = makeReference<StorageInfo>();
			Optional<Value> tag = placement->store->readValue(serverTagKeyFor(toUid(server))).get();
			if (tag.present()) {
				known->second->tag = decodeServerTagValue(tag.get());
			}
		}
		known->second->interf = interf;
	});
}
void crustacean_placement_forget(CrustaceanPlacement* placement, CrustaceanProxyUid server) {
	placement->servers->erase(toUid(server));
}
}
