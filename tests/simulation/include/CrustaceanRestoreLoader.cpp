#include "CrustaceanRestoreLoader.h"
#include "fdbserver/RestoreCommon.actor.h"
#include "fdbserver/StorageMetrics.actor.h"

enum class CrustaceanBackupSource : int32_t { PartitionedLog, Log, Rows };

static CrustaceanBackupSource sourceOf(const LoadingParam& param) {
	if (param.isRangeFile) {
		return CrustaceanBackupSource::Rows;
	}
	return param.isPartitionedLog() ? CrustaceanBackupSource::PartitionedLog : CrustaceanBackupSource::Log;
}

void CrustaceanLoader::configure(const RestoreSysInfoRequest& req) {
	if (peers->appliers.empty()) {
		peers->appliers = req.sysInfo.appliers;
	}
	std::vector<CrustaceanRangeVersion> versions;
	for (const auto& [range, version] : req.rangeVersions) {
		versions.push_back({ { toCrustacean(range.begin), toCrustacean(range.end) }, version });
	}
	crustacean_loader_configure(loader, toCrustacean(versions), toCommonReply(req.reply, identity));
}

void CrustaceanLoader::load(const RestoreLoadFileRequest& req) {
	const LoadingParam& param = req.param;
	peers->open(param.url, param.proxy);
	const std::string proxy = param.proxy.present() ? param.proxy.get() : "";
	CrustaceanRestoreFile file{ toCrustacean(param.asset),
		                        toCrustacean(param.url),
		                        toCrustacean(StringRef(proxy)),
		                        param.blockSize,
		                        param.rangeVersion.present() ? param.rangeVersion.get() : invalidVersion,
		                        int32_t(sourceOf(param)) };
	auto convert = [param](double repeated) { return RestoreLoadFileReply(param, repeated != 0); };
	demand(crustacean_loader_load(loader,
	                              req.batchIndex,
	                              file,
	                              new CrustaceanOrigin{ param.asset, param.isRangeFile },
	                              toReply(req.reply, convert)));
}

void CrustaceanLoader::send(const RestoreSendMutationsToAppliersRequest& req) {
	std::vector<CrustaceanRoute> routes;
	for (const auto& [begin, applier] : req.rangeToApplier) {
		routes.push_back({ toCrustacean(begin), toCrustacean(applier) });
	}
	crustacean_loader_send(
	    loader, req.batchIndex, req.useRangeFile, toCrustacean(routes), toCommonReply(req.reply, identity));
}

struct CrustaceanBlock {
	CrustaceanKey name;
	int64_t offset, length;
};

static RestoreBlock toBlock(const CrustaceanBlock& raw) {
	return { toRef(raw.name).toString(), raw.offset, raw.length };
}

extern "C" {
void crustacean_loader_peers_retain(CrustaceanLoaderPeers* peers) {
	peers->addref();
}
void crustacean_loader_peers_release(CrustaceanLoaderPeers* peers) {
	peers->delref();
}
void crustacean_loader_origin_drop(CrustaceanOrigin* origin) {
	delete origin;
}
CrustaceanOperation* crustacean_loader_read(CrustaceanLoaderPeers* peers, CrustaceanBlock block) {
	return toOperation(readRestoreBlock(peers->container, toBlock(block)));
}
CrustaceanOperation* crustacean_loader_read_rows(CrustaceanLoaderPeers* peers, CrustaceanBlock block) {
	return toOperation(readRestoreRows(peers->container, toBlock(block), peers->database));
}
CrustaceanOperation* crustacean_loader_unseal(CrustaceanLoaderPeers* peers,
                                              CrustaceanKey header,
                                              CrustaceanKey sealed) {
	return toOperation(unsealMutation(toRef(header), toRef(sealed), peers->database));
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
CrustaceanOperation* crustacean_loader_ship(CrustaceanLoaderPeers* peers,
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
	return toOperation(sendBatchRequests(&RestoreApplierInterface::sendMutationVector,
	                                     peers->appliers,
	                                     requests,
	                                     TaskPriority::RestoreLoaderSendMutations));
}
}
