#include "CrustaceanRestoreController.h"
#include "flow/genericactors.actor.h"
#include <bit>

struct CrustaceanAppointment {
	CrustaceanBackupUid worker;
	int32_t title, position;
};

struct CrustaceanLoad {
	CrustaceanBackupUid loader;
	CrustaceanRestoreAsset asset;
	CrustaceanBackupFile file;
};

enum class CrustaceanTitle : int32_t { Loader, Applier, Controller };

using Words = std::vector<uint64_t>;

static Standalone<StringRef> toBytes(const Words& words) {
	return StringRef(reinterpret_cast<const uint8_t*>(words.data()), words.size() * sizeof(uint64_t));
}

static uint64_t encode(const Reference<CrustaceanInventory>& inventory) {
	inventory->addref();
	return reinterpret_cast<uint64_t>(inventory.getPtr());
}

template <class Request, class Make, class Interface>
static std::vector<std::pair<UID, Request>> requestsTo(const std::map<UID, Interface>& roles, Make make) {
	std::vector<std::pair<UID, Request>> requests;
	requests.reserve(roles.size());
	for (const auto& [id, role] : roles) {
		requests.emplace_back(id, make());
	}
	return requests;
}

template <class Interface, class Request, class Describe>
static CrustaceanOperation* collected(RequestStream<Request> Interface::*channel,
                                      const std::map<UID, Interface>& roles,
                                      const std::vector<std::pair<UID, Request>>& requests,
                                      TaskPriority priority,
                                      Describe describe) {
	auto replies = std::make_shared<std::vector<REPLY_TYPE(Request)>>();
	return toOperation(map(getBatchReplies(channel, roles, requests, replies.get(), priority), [=](Void) {
		Words words;
		for (const auto& reply : *replies) {
			describe(words, reply);
		}
		return toBytes(words);
	}));
}

template <class Interface>
static CrustaceanOperation* announced(RequestStream<RestoreVersionBatchRequest> Interface::*channel,
                                      const std::map<UID, Interface>& roles,
                                      int32_t batch) {
	auto requests =
	    requestsTo<RestoreVersionBatchRequest>(roles, [batch]() { return RestoreVersionBatchRequest(batch); });
	return toOperation(sendBatchRequests(channel, roles, requests));
}

template <class Interface>
static CrustaceanOperation* finished(RequestStream<RestoreFinishRequest> Interface::*channel,
                                     const std::map<UID, Interface>& roles,
                                     int32_t terminating) {
	auto requests =
	    requestsTo<RestoreFinishRequest>(roles, [=]() { return RestoreFinishRequest(terminating != 0); });
	return toOperation(sendBatchRequests(channel, roles, requests));
}

static std::vector<CrustaceanBackupUid> namesOf(const std::map<UID, RestoreWorkerInterface>& workers) {
	std::vector<CrustaceanBackupUid> names;
	for (const auto& [id, worker] : workers) {
		names.push_back(toCrustacean(id));
	}
	return names;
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
	param.isRangeFile = load.file.isRange;
	param.rangeVersion = load.file.isRange ? load.file.version : invalidVersion;
	param.blockSize = load.file.blockBytes;
	param.asset = toAsset(load.asset, request);
	return param;
}

static Words toWords(const KeyRange& range) {
	return { uint64_t(range.begin.size()) };
}

CrustaceanController::CrustaceanController(const Database& database,
                                           const RestoreControllerInterface& interface,
                                           const std::map<UID, RestoreWorkerInterface>& workers)
  : fleet(makeReference<CrustaceanFleet>(database, interface, workers)) {
	const std::vector<CrustaceanBackupUid> names = namesOf(workers);
	controller = crustacean_controller_new(
	    toCrustacean(interface.id()), toCrustacean(database), fleet.getPtr(), toCrustacean(names), {});
}

void CrustaceanController::sample(const RestoreSamplesRequest& req) {
	std::vector<CrustaceanSample> samples;
	for (const SampledMutation& sampled : req.samples) {
		samples.push_back({ toCrustacean(sampled.key), sampled.size });
	}
	demand(crustacean_controller_sample(controller, req.batchIndex, toCrustacean(req.id), toCrustacean(samples)));
}

extern "C" {
void crustacean_fleet_retain(CrustaceanFleet* fleet) {
	fleet->addref();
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
CrustaceanInventoryView crustacean_inventory_view(const CrustaceanInventory* inventory) {
	return inventory->view();
}
void crustacean_inventory_release(CrustaceanInventory* inventory) {
	inventory->delref();
}
CrustaceanOperation* crustacean_fleet_recruit(CrustaceanFleet* fleet,
                                              CrustaceanItems<CrustaceanAppointment> appointments) {
	std::vector<std::pair<UID, RestoreRecruitRoleRequest>> requests;
	for (size_t i = 0; i < appointments.count; i++) {
		const CrustaceanAppointment& appointment = appointments.first[i];
		const bool loads = appointment.title == int32_t(CrustaceanTitle::Loader);
		requests.emplace_back(toUid(appointment.worker),
		                      RestoreRecruitRoleRequest(fleet->controller,
		                                                loads ? RestoreRole::Loader : RestoreRole::Applier,
		                                                appointment.position));
	}
	auto enlist = [fleet = Reference<CrustaceanFleet>::addRef(fleet)](Words& words, const RestoreRecruitRoleReply& reply) {
		const bool loads = reply.role == RestoreRole::Loader;
		const UID id = loads ? reply.loader.get().id() : reply.applier.get().id();
		if (loads) {
			fleet->loaders[id] = reply.loader.get();
		} else {
			fleet->appliers[id] = reply.applier.get();
		}
		const CrustaceanTitle title = loads ? CrustaceanTitle::Loader : CrustaceanTitle::Applier;
		words.insert(words.end(), { uint64_t(title), id.first(), id.second() });
	};
	return collected(&RestoreWorkerInterface::recruitRole, fleet->workers, requests, TaskPriority::Low, enlist);
}
CrustaceanOperation* crustacean_fleet_take_inventory(CrustaceanFleet* fleet, const CrustaceanOrder* order) {
	return toOperation(guarded([&] {
		fleet->open(order->request.url, order->request.proxy);
		return listRestoredFiles(fleet->container, fleet->database, order->request);
	}));
}
CrustaceanOperation* crustacean_fleet_rows_range(CrustaceanFleet* fleet, CrustaceanBackupFile file) {
	RangeFile rows{ file.version, uint32_t(file.blockBytes), toRef(file.name).toString(), file.bytes };
	return toOperation(guarded([&] {
		return map(fleet->container->getSnapshotFileKeyRange(rows, fleet->database), [](KeyRange range) {
			return toBytes(toWords(range)).withSuffix(range.begin).withSuffix(range.end);
		});
	}));
}
CrustaceanOperation* crustacean_fleet_share_ranges(CrustaceanFleet* fleet,
                                                   CrustaceanItems<CrustaceanRangeVersion> ranges) {
	RestoreSysInfo sysInfo(fleet->appliers);
	Standalone<VectorRef<std::pair<KeyRangeRef, Version>>> versions;
	for (size_t i = 0; i < ranges.count; i++) {
		const CrustaceanRangeVersion& known = ranges.first[i];
		KeyRangeRef range(toRef(known.range.begin), toRef(known.range.end));
		versions.push_back(versions.arena(), std::make_pair(KeyRangeRef(versions.arena(), range), known.version));
	}
	auto requests = requestsTo<RestoreSysInfoRequest>(
	    fleet->loaders, [&]() { return RestoreSysInfoRequest(sysInfo, versions); });
	return toOperation(sendBatchRequests(&RestoreLoaderInterface::updateRestoreSysInfo, fleet->loaders, requests));
}
CrustaceanOperation* crustacean_fleet_prepare(CrustaceanFleet* fleet, CrustaceanTitle title, int32_t batch) {
	return title == CrustaceanTitle::Loader
	           ? announced(&RestoreLoaderInterface::initVersionBatch, fleet->loaders, batch)
	           : announced(&RestoreApplierInterface::initVersionBatch, fleet->appliers, batch);
}
CrustaceanOperation* crustacean_fleet_load(CrustaceanFleet* fleet,
                                           const CrustaceanOrder* order,
                                           int32_t batch,
                                           CrustaceanItems<CrustaceanLoad> loads) {
	std::vector<std::pair<UID, RestoreLoadFileRequest>> requests;
	for (size_t i = 0; i < loads.count; i++) {
		LoadingParam param = toLoadingParam(loads.first[i], order->request);
		requests.emplace_back(toUid(loads.first[i].loader), RestoreLoadFileRequest(batch, param));
	}
	return collected(&RestoreLoaderInterface::loadFile,
	                 fleet->loaders,
	                 requests,
	                 TaskPriority::RestoreLoaderLoadFiles,
	                 [](Words& words, const RestoreLoadFileReply& reply) { words.push_back(reply.isDuplicated); });
}
CrustaceanOperation* crustacean_fleet_send(CrustaceanFleet* fleet,
                                           int32_t batch,
                                           int32_t cargo,
                                           CrustaceanItems<CrustaceanRoute> routes) {
	std::map<Key, UID> appliers;
	for (size_t i = 0; i < routes.count; i++) {
		appliers[toRef(routes.first[i].begin)] = toUid(routes.first[i].applier);
	}
	auto requests = requestsTo<RestoreSendMutationsToAppliersRequest>(
	    fleet->loaders, [&]() { return RestoreSendMutationsToAppliersRequest(batch, appliers, cargo != 0); });
	return collected(&RestoreLoaderInterface::sendMutations,
	                 fleet->loaders,
	                 requests,
	                 TaskPriority::RestoreLoaderSendMutations,
	                 [](Words&, const RestoreCommonReply&) {});
}
CrustaceanOperation* crustacean_fleet_apply(CrustaceanFleet* fleet, int32_t batch) {
	auto requests = requestsTo<RestoreVersionBatchRequest>(
	    fleet->appliers, [batch]() { return RestoreVersionBatchRequest(batch); });
	return collected(&RestoreApplierInterface::applyToDB,
	                 fleet->appliers,
	                 requests,
	                 TaskPriority::RestoreApplierWriteDB,
	                 [](Words& words, const RestoreCommonReply& reply) { words.push_back(reply.isDuplicated); });
}
CrustaceanOperation* crustacean_fleet_adjust_rates(CrustaceanFleet* fleet,
                                                   int32_t batch,
                                                   CrustaceanItems<double> megabytes) {
	const double* next = megabytes.first;
	auto requests = requestsTo<RestoreUpdateRateRequest>(
	    fleet->appliers, [&]() { return RestoreUpdateRateRequest(batch, *next++); });
	return collected(&RestoreApplierInterface::updateRate,
	                 fleet->appliers,
	                 requests,
	                 TaskPriority::DefaultEndpoint,
	                 [](Words& words, const RestoreUpdateRateReply& reply) {
		                 words.push_back(std::bit_cast<uint64_t>(reply.remainMB));
	                 });
}
CrustaceanOperation* crustacean_fleet_conclude(CrustaceanFleet* fleet, int32_t batch) {
	return announced(&RestoreLoaderInterface::finishVersionBatch, fleet->loaders, batch);
}
CrustaceanOperation* crustacean_fleet_finish(CrustaceanFleet* fleet, CrustaceanTitle title, int32_t terminating) {
	return title == CrustaceanTitle::Loader
	           ? finished(&RestoreLoaderInterface::finishRestore, fleet->loaders, terminating)
	           : finished(&RestoreApplierInterface::finishRestore, fleet->appliers, terminating);
}
}
