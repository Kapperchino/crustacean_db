#include "CrustaceanCatalog.h"
#include "CrustaceanMemoryStore.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbclient/Tenant.h"

Reference<KeyRangeMap<Version>> CrustaceanAttendant::versionsOf(CrustaceanKey name) const {
	Reference<KeyRangeMap<Version>>& versions = proxy.uid_applyMutationsData[toRef(name)].keyVersion;
	if (!versions) {
		versions = makeReference<KeyRangeMap<Version>>();
	}
	return versions;
}

extern "C" {
void crustacean_attendant_retire(CrustaceanAttendant* attendant, CrustaceanProxyTags tag, int64_t version) {
	attendant->logSystem->pop(version, toTag(*tag.first));
	attendant->proxy.tag_popped[toTag(*tag.first)] = version;
}
void crustacean_attendant_tenant_added(CrustaceanAttendant* attendant, int64_t id, CrustaceanKey name) {
	attendant->proxy.tenantMap[id] = toRef(name);
}
void crustacean_attendant_tenants_removed(CrustaceanAttendant* attendant, int64_t first, int64_t end) {
	auto& tenants = attendant->proxy.tenantMap;
	tenants.erase(tenants.lower_bound(first), tenants.lower_bound(end));
}
int32_t crustacean_attendant_restores(CrustaceanAttendant* attendant) {
	return attendant->proxy.firstProxy;
}
void crustacean_attendant_advance(CrustaceanAttendant* attendant, CrustaceanRestore restore) {
	ProxyCommitData& proxy = attendant->proxy;
	Reference<KeyRangeMap<Version>> versions = attendant->versionsOf(restore.name);
	ApplyMutationsData& progress = proxy.uid_applyMutationsData[toRef(restore.name)];
	progress.endVersion = restore.end;
	if (!progress.worker.isValid() || progress.worker.isReady()) {
		progress.worker = applyMutations(proxy.cx,
		                                 toRef(restore.name),
		                                 toRef(restore.addedPrefix),
		                                 toRef(restore.removedPrefix),
		                                 restore.begin,
		                                 &progress.endVersion,
		                                 proxy.commit,
		                                 &proxy.committedVersion,
		                                 versions,
		                                 &proxy.tenantMap,
		                                 attendant->provisional);
	}
}
void crustacean_attendant_set_version(CrustaceanAttendant* attendant,
                                      CrustaceanKey name,
                                      CrustaceanKey key,
                                      int64_t version) {
	attendant->versionsOf(name)->rawInsert(toRef(key), version);
}
void crustacean_attendant_clear_versions(CrustaceanAttendant* attendant, CrustaceanKey name, CrustaceanSpan keys) {
	attendant->versionsOf(name)->rawErase(toRef(keys));
}
void crustacean_attendant_forget_between(CrustaceanAttendant* attendant, CrustaceanKey first, CrustaceanKey end) {
	auto& restores = attendant->proxy.uid_applyMutationsData;
	restores.erase(restores.lower_bound(toRef(first)), restores.lower_bound(toRef(end)));
}
void crustacean_attendant_forget_from(CrustaceanAttendant* attendant, CrustaceanKey first) {
	auto& restores = attendant->proxy.uid_applyMutationsData;
	restores.erase(restores.lower_bound(toRef(first)), restores.end());
}
}

template <class R, class T>
static CrustaceanCollector<R> collectInto(std::vector<T>& items) {
	return { &items, [](void* items, R item) {
		        if constexpr (std::is_same_v<R, CrustaceanProxyTag>) {
			        static_cast<std::vector<T>*>(items)->push_back(toTag(item));
		        } else {
			        static_cast<std::vector<T>*>(items)->push_back(item);
		        }
	        } };
}

void CrustaceanRegistry::open(IKeyValueStore* store, UID id) {
	catalog.reset(
	    crustacean_catalog_create(static_cast<CrustaceanMemoryStore*>(store)->handle(), toCrustacean(id)));
}

bool CrustaceanRegistry::apply(CrustaceanMetadataBatch batch, CrustaceanAttendant attendant) {
	return reconfigures(crustacean_catalog_apply(catalog.get(), batch, &attendant, attendant.version));
}

std::vector<Tag> CrustaceanRegistry::tagsAt(KeyRef key) const {
	std::vector<Tag> tags;
	crustacean_catalog_tags(catalog.get(), toCrustacean(key), collectInto<CrustaceanProxyTag>(tags));
	return tags;
}

std::vector<Tag> CrustaceanRegistry::audience(const MutationRef& mutation) const {
	if (!isSingleKeyMutation((MutationRef::Type)mutation.type)) {
		ASSERT_EQ(mutation.type, MutationRef::ClearRange);
		[[maybe_unused]] KeyRangeRef ordered(mutation.param1, mutation.param2);
	}
	std::vector<Tag> tags;
	crustacean_catalog_audience(catalog.get(), &mutation, collectInto<CrustaceanProxyTag>(tags));
	return tags;
}

std::vector<CrustaceanCharge> CrustaceanRegistry::chargeWrite(const MutationRef& mutation,
                                                              double transactionCost) const {
	ASSERT(transactionCost > 0);
	std::vector<CrustaceanCharge> charges;
	crustacean_catalog_charge_write(catalog.get(),
	                                &mutation,
	                                { transactionCost,
	                                  double(getWriteOperationCost(mutation.expectedSize())),
	                                  double(CLIENT_KNOBS->COMMIT_SAMPLE_COST) },
	                                collectInto<CrustaceanCharge>(charges));
	return charges;
}

std::vector<CrustaceanCharge> CrustaceanRegistry::chargeClear(const MutationRef& mutation,
                                                              int index,
                                                              std::deque<std::pair<int, uint64_t>>& costs) const {
	std::vector<CrustaceanClearCost> pending;
	for (const auto& [clear, cost] : costs) {
		pending.push_back({ clear, cost });
	}
	std::vector<CrustaceanCharge> charges;
	size_t used = crustacean_catalog_charge_clear(catalog.get(),
	                                              &mutation,
	                                              index,
	                                              { pending.data(), pending.size() },
	                                              collectInto<CrustaceanCharge>(charges));
	costs.erase(costs.begin(), costs.begin() + used);
	return charges;
}

void CrustaceanRegistry::visitBackups(const MutationRef& mutation, const BackupVisitor& visit) const {
	struct Clip {
		KeyRangeRef keys;
		std::vector<KeyRef> destinations;
	};
	std::vector<Clip> clips;
	crustacean_catalog_backups(
	    catalog.get(),
	    &mutation,
	    &clips,
	    [](void* context, CrustaceanSpan clip, CrustaceanKeys destinations) {
		    std::vector<KeyRef> names;
		    std::transform(destinations.first,
		                   destinations.first + destinations.count,
		                   std::back_inserter(names),
		                   [](const CrustaceanKey& destination) { return toRef(destination); });
		    static_cast<std::vector<Clip>*>(context)->push_back({ toRef(clip), std::move(names) });
	    });
	for (const Clip& clip : clips) {
		visit(clip.keys, clip.destinations);
	}
}

Optional<int64_t> CrustaceanRegistry::tenant(TenantNameRef name) const {
	std::vector<int64_t> ids;
	crustacean_catalog_tenant(catalog.get(), toCrustacean(name), collectInto<int64_t>(ids));
	return ids.empty() ? Optional<int64_t>() : ids.front();
}

EncryptCipherDomainId CrustaceanRegistry::domain(const MutationRef& mutation, CrustaceanKeyring keyring) const {
	CrustaceanDomain domain = crustacean_catalog_domain(catalog.get(), mutation, keyring);
	switch (domain.kind) {
	case CrustaceanDomainKind::System:
		return SYSTEM_KEYSPACE_ENCRYPT_DOMAIN_ID;
	case CrustaceanDomainKind::Default:
		return FDB_DEFAULT_ENCRYPT_DOMAIN_ID;
	case CrustaceanDomainKind::Tenant:
		return domain.tenant;
	}
	UNREACHABLE();
}

bool CrustaceanRegistry::admits(VectorRef<int64_t> written, VectorRef<MutationRef> mutations) const {
	return crustacean_catalog_admits(
	    catalog.get(), { written.begin(), size_t(written.size()) }, { mutations.begin(), size_t(mutations.size()) });
}

CrustaceanAccess CrustaceanRegistry::splitRawAccess(Arena& arena,
                                                    VectorRef<MutationRef>& mutations,
                                                    std::unordered_set<int64_t>& tenants) const {
	struct Rewrite {
		Arena& arena;
		const VectorRef<MutationRef>& original;
		VectorRef<MutationRef> split;
		size_t copied = 0;

		void copyUntil(size_t position) {
			split.append(arena, original.begin() + copied, position - copied);
			copied = position;
		}
	};
	Rewrite rewrite{ arena, mutations, {} };
	std::vector<int64_t> owners;
	CrustaceanAccess access = crustacean_catalog_check_raw_access(
	    catalog.get(),
	    { mutations.begin(), size_t(mutations.size()) },
	    collectInto<int64_t>(owners),
	    &rewrite,
	    [](void* context, size_t position, CrustaceanProxySpans clears) {
		    Rewrite& rewrite = *static_cast<Rewrite*>(context);
		    rewrite.copyUntil(position);
		    std::for_each_n(clears.first, clears.count, [&](const CrustaceanSpan& clear) {
			    rewrite.split.emplace_back_deep(
			        rewrite.arena, MutationRef::ClearRange, toRef(clear.begin), toRef(clear.end));
		    });
		    if (clears.count == 0) {
			    MutationRef nothing = rewrite.original[position];
			    nothing.type = MutationRef::NoOp;
			    rewrite.split.push_back(rewrite.arena, nothing);
		    }
		    rewrite.copied = position + 1;
	    });
	if (access == CrustaceanAccess::InvertedClear) {
		throw inverted_range();
	}
	if (access == CrustaceanAccess::Allowed) {
		rewrite.copyUntil(mutations.size());
		mutations = rewrite.split;
		tenants.insert(owners.begin(), owners.end());
	}
	return access;
}

KeyRange CrustaceanRegistry::shardAt(KeyRef key) const {
	KeyRange shard;
	CrustaceanLocationVisitor visitor{ &shard,
		                               [](void* context, CrustaceanKey begin, CrustaceanKey end, CrustaceanHosts) {
		                                   *static_cast<KeyRange*>(context) = KeyRangeRef(toRef(begin), toRef(end));
		                               } };
	crustacean_catalog_locate_containing(catalog.get(), toCrustacean(key), visitor);
	return shard;
}

GetKeyServerLocationsReply CrustaceanRegistry::locate(GetKeyServerLocationsRequest& req) const {
	struct Answer {
		GetKeyServerLocationsRequest& req;
		GetKeyServerLocationsReply reply;
	};
	Answer answer{ req, {} };
	CrustaceanLocationVisitor visitor{
		&answer, [](void* context, CrustaceanKey begin, CrustaceanKey end, CrustaceanHosts hosts) {
		    Answer& answer = *static_cast<Answer*>(context);
		    std::vector<StorageServerInterface> servers;
		    std::for_each_n(hosts.first, hosts.count, [&](const CrustaceanHost& host) {
			    const StorageServerInterface& server = contactOf(host.contact);
			    servers.push_back(server);
			    answer.reply.resultsTagMapping.emplace_back(server.id(), toTag(host.tag));
			    if (host.twin) {
				    answer.reply.resultsTssMapping.emplace_back(server.id(), contactOf(host.twin));
			    }
		    });
		    answer.reply.results.emplace_back(
		        KeyRangeRef(answer.reply.arena,
		                    TenantAPI::clampRangeToTenant(
		                        KeyRangeRef(toRef(begin), toRef(end)), answer.req.tenant, answer.req.arena)),
		        servers);
	    }
	};
	if (req.end.present()) {
		const auto search = req.reverse ? crustacean_catalog_locate_downwards : crustacean_catalog_locate_upwards;
		search(catalog.get(), toCrustacean(req.begin), toCrustacean(req.end.get()), std::max(0, req.limit), visitor);
	} else {
		const auto search = req.reverse ? crustacean_catalog_locate_before : crustacean_catalog_locate_containing;
		search(catalog.get(), toCrustacean(req.begin), visitor);
	}
	return answer.reply;
}
