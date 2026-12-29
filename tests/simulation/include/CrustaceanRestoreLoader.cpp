#include "CrustaceanRestoreLoader.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/GetEncryptCipherKeys.h"
#include "fdbserver/StorageMetrics.actor.h"

enum class CrustaceanBackupSource : int32_t { PartitionedLog, Log, Rows };

static CrustaceanBackupSource sourceOf(const LoadingParam& param) {
	if (param.isRangeFile) {
		return CrustaceanBackupSource::Rows;
	}
	return param.isPartitionedLog() ? CrustaceanBackupSource::PartitionedLog : CrustaceanBackupSource::Log;
}

static CrustaceanRestoreFile toFile(const LoadingParam& param) {
	return { toCrustacean(param.asset),
		     toCrustacean(param.url),
		     param.proxy.present() ? toCrustacean(StringRef(param.proxy.get())) : CrustaceanKey{},
		     param.blockSize,
		     param.rangeVersion.present() ? param.rangeVersion.get() : invalidVersion,
		     int32_t(sourceOf(param)) };
}

CrustaceanLoaderPage CrustaceanLoaderLetter::open(const CrustaceanLoaderPost& post) {
	const UID id = post.loader.id();
	CrustaceanLoaderPage page{};
	page.topic = topic;
	std::visit(CrustaceanOverloads{
	               [&](const RestoreSimpleRequest& req) { page.reply = toCommonReply(req.reply, id); },
	               [&](const RestoreSysInfoRequest& req) {
		               post.peers->meet(req.sysInfo);
		               for (const auto& [range, version] : req.rangeVersions) {
			               versions.push_back({ { toCrustacean(range.begin), toCrustacean(range.end) }, version });
		               }
		               page.versions = toCrustacean(versions);
		               page.reply = toCommonReply(req.reply, id);
	               },
	               [&](const RestoreLoadFileRequest& req) {
		               page.batch = req.batchIndex;
		               page.file = toFile(req.param);
		               page.origin = new CrustaceanOrigin{ req.param.asset, req.param.isRangeFile };
		               page.reply = toReply(req.reply, [param = req.param](double repeated) {
			               return RestoreLoadFileReply(param, repeated != 0);
		               });
	               },
	               [&](const RestoreSendMutationsToAppliersRequest& req) {
		               for (const auto& [begin, applier] : req.rangeToApplier) {
			               routes.push_back({ toCrustacean(begin), toCrustacean(applier) });
		               }
		               page.batch = req.batchIndex;
		               page.choice = req.useRangeFile;
		               page.routes = toCrustacean(routes);
		               page.reply = toCommonReply(req.reply, id);
	               },
	               [&](const RestoreVersionBatchRequest& req) {
		               page.batch = req.batchIndex;
		               page.reply = toCommonReply(req.reply, id);
	               },
	               [&](const RestoreFinishRequest& req) {
		               page.choice = req.terminate;
		               page.reply = toCommonReply(req.reply, id);
	               } },
	           request);
	return page;
}

extern "C" {
CrustaceanLoaderKnobs crustacean_loader_knobs() {
	return {};
}
CrustaceanOperation* crustacean_loader_next(const CrustaceanLoaderPost* post) {
	const RestoreLoaderInterface& loader = post->loader;
	return nextLetter<CrustaceanLoaderLetter>(loader.heartbeat,
	                                          loader.updateRestoreSysInfo,
	                                          loader.loadFile,
	                                          loader.sendMutations,
	                                          loader.initVersionBatch,
	                                          loader.finishVersionBatch,
	                                          loader.finishRestore);
}
CrustaceanLoaderPage crustacean_loader_open_letter(const CrustaceanLoaderPost* post, CrustaceanLoaderLetter* letter) {
	return letter->open(*post);
}
void crustacean_loader_letter_drop(CrustaceanLoaderLetter* letter) {
	delete letter;
}
void crustacean_loader_drop(CrustaceanLoaderPost* post) {
	delete post;
}
CrustaceanLoaderPeers* crustacean_loader_peers(const CrustaceanLoaderPost* post) {
	return Reference<CrustaceanLoaderPeers>(post->peers).extractPtr();
}
void crustacean_loader_peers_release(CrustaceanLoaderPeers* peers) {
	peers->delref();
}
CrustaceanOutcome crustacean_loader_visit(CrustaceanLoaderPeers* peers, CrustaceanKey url, CrustaceanKey proxy) {
	return attempted([&] {
		peers->open(toRef(url), proxy.count ? Optional<std::string>(toRef(proxy).toString()) : Optional<std::string>());
	});
}
void crustacean_loader_origin_drop(CrustaceanOrigin* origin) {
	delete origin;
}
CrustaceanOperation* crustacean_loader_open(CrustaceanLoaderPeers* peers, CrustaceanKey name) {
	return toOperation(guarded([&] { return peers->container->readFile(toRef(name).toString()); }));
}
CrustaceanOperation* crustacean_loader_unseal(CrustaceanLoaderPeers* peers,
                                              CrustaceanKey header,
                                              CrustaceanKey sealed) {
	return toOperation(guarded([&] {
		Standalone<MutationRef> mutation(MutationRef(MutationRef::Encrypted, toRef(header), toRef(sealed)));
		std::unordered_set<BlobCipherDetails> details;
		mutation.updateEncryptCipherDetails(details);
		Reference<AsyncVar<ClientDBInfo> const> info = peers->database->clientInfo;
		return map(GetEncryptCipherKeys<ClientDBInfo>::getEncryptCipherKeys(info, details, BlobCipherMetrics::BACKUP),
		           [mutation](const std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>>& keys) {
			           Arena arena;
			           MutationRef unsealed = mutation.decrypt(keys, arena, BlobCipherMetrics::BACKUP);
			           return BinaryWriter::toValue(unsealed, AssumeVersion(g_network->protocolVersion()));
		           });
	}));
}
int64_t crustacean_loader_sample(CrustaceanKey key, int64_t bytes) {
	ByteSampleInfo info = isKeyValueInSample(toRef(key), bytes);
	return info.inSample ? info.sampledSize : -1;
}
CrustaceanOperation* crustacean_loader_send_samples(CrustaceanLoaderPeers* peers,
                                                    int32_t batch,
                                                    CrustaceanItems<CrustaceanSample> samples) {
	SampledMutationsVec sampled;
	for (size_t i = 0; i < samples.count; i++) {
		const CrustaceanSample& sample = samples.first[i];
		sampled.push_back_deep(sampled.arena(), SampledMutation(toRef(sample.key), sample.bytes));
	}
	RestoreSamplesRequest request(deterministicRandom()->randomUniqueID(), batch, sampled);
	return toOperation(success(peers->controller.samples.getReply(request)));
}
CrustaceanErrands* crustacean_loader_ship(CrustaceanLoaderPeers* peers,
                                        const CrustaceanOrigin* origin,
                                        CrustaceanConsignment consignment) {
	std::vector<std::pair<UID, RestoreSendVersionedMutationsRequest>> requests;
	requests.reserve(consignment.parcels.count);
	for (size_t i = 0; i < consignment.parcels.count; i++) {
		const CrustaceanParcel& parcel = consignment.parcels.first[i];
		VersionedMutationsVec changes;
		for (size_t j = 0; j < parcel.changes.count; j++) {
			const CrustaceanDated& dated = parcel.changes.first[j];
			MutationRef mutation(MutationRef::Type(dated.kind), toRef(dated.first), toRef(dated.second));
			changes.push_back_deep(changes.arena(),
			                       VersionedMutation(mutation, LogMessageVersion(dated.version, dated.sub)));
		}
		requests.emplace_back(
		    toUid(parcel.applier),
		    RestoreSendVersionedMutationsRequest(
		        consignment.batch, origin->asset, consignment.index, origin->isRangeFile, changes));
	}
	return toErrands(&RestoreApplierInterface::sendMutationVector,
	               peers->appliers,
	               std::move(requests),
	               TaskPriority::RestoreLoaderSendMutations);
}
}
