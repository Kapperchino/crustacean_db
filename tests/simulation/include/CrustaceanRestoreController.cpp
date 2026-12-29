#include "CrustaceanRestoreController.h"
#include "CrustaceanMailroom.h"

struct CrustaceanAppointment {
	CrustaceanBackupUid worker;
	int32_t title, position;
};

struct CrustaceanLoad {
	CrustaceanBackupUid loader;
	CrustaceanRestoreAsset asset;
	int64_t version, blockBytes;
	int32_t holdsRows;
};

struct CrustaceanInvitee {
	CrustaceanTitle title;
	CrustaceanBackupUid id;
};

template <class Interface>
static CrustaceanErrands* announced(RequestStream<RestoreVersionBatchRequest> Interface::*channel,
                                  const std::map<UID, Interface>& roles,
                                  int32_t batch,
                                  TaskPriority priority = TaskPriority::Low) {
	return toErrands(channel,
	               roles,
	               requestsTo<RestoreVersionBatchRequest>(roles, [batch]() { return RestoreVersionBatchRequest(batch); }),
	               priority);
}

template <class Interface>
static CrustaceanErrands* finished(RequestStream<RestoreFinishRequest> Interface::*channel,
                                 const std::map<UID, Interface>& roles,
                                 int32_t terminating) {
	return toErrands(channel, roles, requestsTo<RestoreFinishRequest>(roles, [=]() {
		               return RestoreFinishRequest(terminating != 0);
	               }));
}

static RestoreAsset toAsset(const CrustaceanRestoreAsset& raw, const RestoreRequest& request) {
	RestoreAsset asset;
	asset.uid = toUid(raw.id);
	asset.beginVersion = raw.begin;
	asset.endVersion = raw.end;
	asset.range = request.range;
	asset.fileIndex = raw.file;
	asset.partitionId = raw.partition;
	asset.filename = toRef(raw.name).toString();
	asset.offset = raw.offset;
	asset.len = raw.length;
	asset.addPrefix = request.addPrefix;
	asset.removePrefix = request.removePrefix;
	asset.batchIndex = raw.batch;
	return asset;
}

static LoadingParam toLoadingParam(const CrustaceanLoad& load, const RestoreRequest& request) {
	LoadingParam param;
	param.url = request.url;
	param.isRangeFile = load.holdsRows;
	param.rangeVersion = load.holdsRows ? load.version : invalidVersion;
	param.blockSize = load.blockBytes;
	param.asset = toAsset(load.asset, request);
	return param;
}

extern "C" {
CrustaceanControllerKnobs crustacean_controller_knobs() {
	return {};
}
int64_t crustacean_versions_per_second() {
	return CLIENT_KNOBS->CORE_VERSIONSPERSECOND;
}
CrustaceanBackupUid crustacean_fleet_id(const CrustaceanFleet* fleet) {
	return toCrustacean(fleet->controller.id());
}
void crustacean_fleet_workers(const CrustaceanFleet* fleet, CrustaceanCollector<CrustaceanBackupUid> workers) {
	for (const auto& [id, worker] : fleet->workers) {
		workers(toCrustacean(id));
	}
}
CrustaceanOperation* crustacean_samples_next(const RestoreControllerInterface* controller) {
	return nextLetter<CrustaceanSamplesLetter>(controller->samples);
}
CrustaceanSamplesPage crustacean_samples_open(CrustaceanSamplesLetter* letter) {
	return letter->open();
}
void crustacean_samples_letter_drop(CrustaceanSamplesLetter* letter) {
	delete letter;
}
void crustacean_samples_drop(RestoreControllerInterface* controller) {
	delete controller;
}
void crustacean_fleet_release(CrustaceanFleet* fleet) {
	fleet->delref();
}
CrustaceanOutcome crustacean_order_read(CrustaceanKey stored) {
	return attempted([&] { return new CrustaceanOrder(decodeRestoreRequestValue(toRef(stored))); });
}
struct CrustaceanBrief {
	CrustaceanBackupUid id;
	int64_t target;
	CrustaceanSpan range;
	CrustaceanKey url, added, removed, description;
};
CrustaceanBrief crustacean_order_brief(const CrustaceanOrder* order) {
	const RestoreRequest& request = order->request;
	return { toCrustacean(request.randomUid),
		     request.targetVersion,
		     { toCrustacean(request.range.begin), toCrustacean(request.range.end) },
		     toCrustacean(request.url),
		     toCrustacean(request.addPrefix),
		     toCrustacean(request.removePrefix),
		     toCrustacean(StringRef(order->description)) };
}
void crustacean_order_drop(CrustaceanOrder* order) {
	delete order;
}
CrustaceanOutcome crustacean_fleet_container(CrustaceanFleet* fleet, const CrustaceanOrder* order) {
	return attempted([&] { return fleet->open(order->request.url, order->request.proxy); });
}
CrustaceanErrands* crustacean_fleet_recruit(CrustaceanFleet* fleet, CrustaceanItems<CrustaceanAppointment> appointments) {
	std::vector<std::pair<UID, RestoreRecruitRoleRequest>> requests;
	for (size_t i = 0; i < appointments.count; i++) {
		const CrustaceanAppointment& appointment = appointments.first[i];
		const bool loads = appointment.title == int32_t(CrustaceanTitle::Loader);
		requests.emplace_back(toUid(appointment.worker),
		                      RestoreRecruitRoleRequest(fleet->controller,
		                                                loads ? RestoreRole::Loader : RestoreRole::Applier,
		                                                appointment.position));
	}
	return toErrands(&RestoreWorkerInterface::recruitRole, fleet->workers, std::move(requests));
}
CrustaceanInvitee crustacean_fleet_enlist(CrustaceanFleet* fleet, const RestoreRecruitRoleReply* reply) {
	if (reply->role == RestoreRole::Loader) {
		const RestoreLoaderInterface& loader = reply->loader.get();
		fleet->loaders[loader.id()] = loader;
		return { CrustaceanTitle::Loader, toCrustacean(loader.id()) };
	}
	const RestoreApplierInterface& applier = reply->applier.get();
	fleet->appliers[applier.id()] = applier;
	return { CrustaceanTitle::Applier, toCrustacean(applier.id()) };
}
void crustacean_recruit_drop(RestoreRecruitRoleReply* reply) {
	delete reply;
}
CrustaceanErrands* crustacean_fleet_share_ranges(CrustaceanFleet* fleet, CrustaceanItems<CrustaceanRangeVersion> ranges) {
	RestoreSysInfo sysInfo(fleet->appliers);
	Standalone<VectorRef<std::pair<KeyRangeRef, Version>>> versions;
	for (size_t i = 0; i < ranges.count; i++) {
		const CrustaceanRangeVersion& known = ranges.first[i];
		KeyRangeRef range(toRef(known.range.begin), toRef(known.range.end));
		versions.push_back(versions.arena(), std::make_pair(KeyRangeRef(versions.arena(), range), known.version));
	}
	return toErrands(&RestoreLoaderInterface::updateRestoreSysInfo,
	               fleet->loaders,
	               requestsTo<RestoreSysInfoRequest>(fleet->loaders,
	                                                 [&]() { return RestoreSysInfoRequest(sysInfo, versions); }));
}
CrustaceanErrands* crustacean_fleet_prepare(CrustaceanFleet* fleet, CrustaceanTitle title, int32_t batch) {
	return title == CrustaceanTitle::Loader
	           ? announced(&RestoreLoaderInterface::initVersionBatch, fleet->loaders, batch)
	           : announced(&RestoreApplierInterface::initVersionBatch, fleet->appliers, batch);
}
CrustaceanErrands* crustacean_fleet_load(CrustaceanFleet* fleet,
                                       const CrustaceanOrder* order,
                                       int32_t batch,
                                       CrustaceanItems<CrustaceanLoad> loads) {
	std::vector<std::pair<UID, RestoreLoadFileRequest>> requests;
	for (size_t i = 0; i < loads.count; i++) {
		LoadingParam param = toLoadingParam(loads.first[i], order->request);
		requests.emplace_back(toUid(loads.first[i].loader), RestoreLoadFileRequest(batch, param));
	}
	return toErrands(&RestoreLoaderInterface::loadFile,
	               fleet->loaders,
	               std::move(requests),
	               TaskPriority::RestoreLoaderLoadFiles);
}
CrustaceanErrands* crustacean_fleet_send(CrustaceanFleet* fleet,
                                       int32_t batch,
                                       int32_t cargo,
                                       CrustaceanItems<CrustaceanRoute> routes) {
	std::map<Key, UID> appliers;
	for (size_t i = 0; i < routes.count; i++) {
		appliers[toRef(routes.first[i].begin)] = toUid(routes.first[i].applier);
	}
	return toErrands(&RestoreLoaderInterface::sendMutations,
	               fleet->loaders,
	               requestsTo<RestoreSendMutationsToAppliersRequest>(
	                   fleet->loaders,
	                   [&]() { return RestoreSendMutationsToAppliersRequest(batch, appliers, cargo != 0); }),
	               TaskPriority::RestoreLoaderSendMutations);
}
CrustaceanErrands* crustacean_fleet_apply(CrustaceanFleet* fleet, int32_t batch) {
	return announced(
	    &RestoreApplierInterface::applyToDB, fleet->appliers, batch, TaskPriority::RestoreApplierWriteDB);
}
CrustaceanErrands* crustacean_fleet_adjust_rates(CrustaceanFleet* fleet, int32_t batch, CrustaceanItems<double> megabytes) {
	const double* next = megabytes.first;
	return toErrands(&RestoreApplierInterface::updateRate,
	               fleet->appliers,
	               requestsTo<RestoreUpdateRateRequest>(
	                   fleet->appliers, [&]() { return RestoreUpdateRateRequest(batch, *next++); }),
	               TaskPriority::DefaultEndpoint);
}
CrustaceanErrands* crustacean_fleet_conclude(CrustaceanFleet* fleet, int32_t batch) {
	return announced(&RestoreLoaderInterface::finishVersionBatch, fleet->loaders, batch);
}
CrustaceanErrands* crustacean_fleet_finish(CrustaceanFleet* fleet, CrustaceanTitle title, int32_t terminating) {
	return title == CrustaceanTitle::Loader
	           ? finished(&RestoreLoaderInterface::finishRestore, fleet->loaders, terminating)
	           : finished(&RestoreApplierInterface::finishRestore, fleet->appliers, terminating);
}
}
