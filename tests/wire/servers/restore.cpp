#include "fdbclient/RestoreInterface.h"
#include "fdbserver/RestoreUtil.h"
#include "fdbserver/RestoreWorkerInterface.actor.h"

#include "../harness.h"
#include "areas.h"

namespace {

RestoreLoaderInterface loader() {
	RestoreLoaderInterface loader;
	loader.nodeID = uid(100);
	loader.role = RestoreRole::Loader;
	open(loader.heartbeat, 101);
	open(loader.updateRestoreSysInfo, 102);
	open(loader.loadFile, 103);
	open(loader.sendMutations, 104);
	open(loader.initVersionBatch, 105);
	open(loader.finishVersionBatch, 106);
	open(loader.collectRestoreRoleInterfaces, 107);
	open(loader.finishRestore, 108);
	return loader;
}

RestoreApplierInterface applier(int index) {
	RestoreApplierInterface applier;
	applier.nodeID = uid(110 + index);
	applier.role = RestoreRole::Applier;
	open(applier.heartbeat, 113);
	open(applier.sendMutationVector, 114);
	open(applier.applyToDB, 115);
	open(applier.initVersionBatch, 116);
	open(applier.collectRestoreRoleInterfaces, 117);
	open(applier.finishRestore, 118);
	open(applier.updateRate, 119);
	return applier;
}

RestoreControllerInterface controller() {
	RestoreControllerInterface controller;
	controller.nodeID = uid(120);
	controller.role = RestoreRole::Controller;
	open(controller.samples, 121);
	return controller;
}

RestoreAsset asset() {
	RestoreAsset asset;
	asset.uid = uid(130);
	asset.beginVersion = 131;
	asset.endVersion = 132;
	asset.range = range(0);
	asset.fileIndex = 133;
	asset.partitionId = 134;
	asset.filename = "logs/one";
	asset.offset = 135;
	asset.len = 136;
	asset.addPrefix = "added"_sr;
	asset.removePrefix = "removed"_sr;
	asset.batchIndex = 137;
	return asset;
}

LoadingParam parameters(int size) {
	LoadingParam param;
	param.isRangeFile = true;
	param.url = "file:///backup"_sr;
	param.proxy = maybe(size, std::string("proxy:80"));
	param.rangeVersion = maybe(size, Version(140));
	param.blockSize = 141;
	param.asset = asset();
	return param;
}

void recruiting() {
	RestoreWorkerInterface worker;
	worker.interfID = uid(1);
	open(worker.heartbeat, 2);
	open(worker.recruitRole, 3);
	open(worker.terminateWorker, 4);
	visit("worker", worker);
	visit("simple", awaiting(RestoreSimpleRequest(), 5));
	answer("common", RestoreCommonReply(uid(6), true));
	visit("recruit", awaiting(RestoreRecruitRoleRequest(controller(), RestoreRole::Applier, 7), 8));
	RestoreRecruitRoleReply neither;
	neither.id = uid(9);
	neither.role = RestoreRole::Invalid;
	answer("neither_recruited", neither);
	answer("loader_recruited", RestoreRecruitRoleReply(uid(10), RestoreRole::Loader, loader()));
	answer("applier_recruited", RestoreRecruitRoleReply(uid(11), RestoreRole::Applier, applier(0)));
	each("system_info", [](int size) {
		RestoreSysInfoRequest request;
		for (int index = 0; index < size; ++index) {
			request.sysInfo.appliers[uid(12 + index)] = applier(index);
			request.rangeVersions.push_back(request.rangeVersions.arena(),
			                                std::pair<KeyRangeRef, Version>(range(index), 15 + index));
		}
		return awaiting(request, 18);
	});
}

void loading() {
	each("samples", [](int size) {
		RestoreSamplesRequest request;
		request.id = uid(19);
		request.batchIndex = 20;
		request.samples = packed<SampledMutation>(
		    size, [](int index) { return SampledMutation(numbered("sample", index), 21 + index); });
		return awaiting(request, 24);
	});
	each("load_file", [](int size) {
		LoadingParam param = parameters(size);
		return awaiting(RestoreLoadFileRequest(25, param), 26);
	});
	each_answer("file_loaded", [](int size) { return RestoreLoadFileReply(parameters(size), true); });
	each("send_mutations", [](int size) {
		RestoreSendMutationsToAppliersRequest request;
		request.batchIndex = 27;
		for (int index = 0; index < size; ++index) {
			request.rangeToApplier[numbered("begin", index)] = uid(28 + index);
		}
		request.useRangeFile = true;
		return awaiting(request, 31);
	});
	each("mutations", [](int size) {
		RestoreSendVersionedMutationsRequest request;
		request.batchIndex = 32;
		request.asset = asset();
		request.msgIndex = 33;
		request.isRangeFile = true;
		request.versionedMutations = packed<VersionedMutation>(size, [](int index) {
			static Arena arena;
			return VersionedMutation(mutation(arena, index), LogMessageVersion(34 + index, 37 + index));
		});
		return awaiting(request, 40);
	});
	visit("version_batch", awaiting(RestoreVersionBatchRequest(41), 42));
	visit("finish", awaiting(RestoreFinishRequest(true), 43));
	visit("update_rate", awaiting(RestoreUpdateRateRequest(44, 45.5), 46));
	answer("rate_updated", RestoreUpdateRateReply(uid(47), 48.5));
}

}

void restoring() {
	recruiting();
	loading();
}
