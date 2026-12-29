#include "fdbclient/ClusterInterface.h"
#include "fdbserver/ConfigBroadcastInterface.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "fdbserver/WorkerInterface.actor.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

ConfigBroadcastInterface broadcasts() {
	BinaryWriter writer(AssumeVersion(currentProtocolVersion()));
	writer << uid(764) << endpoint(760) << endpoint(761) << endpoint(762) << endpoint(763);
	return BinaryReader::fromStringRef<ConfigBroadcastInterface>(writer.toValue(),
	                                                             AssumeVersion(currentProtocolVersion()));
}

RegisterWorkerRequest registration(int size) {
	RegisterWorkerRequest request;
	request.wi = sample::worker(size);
	request.initialClass = ProcessClass(ProcessClass::LogClass, ProcessClass::AutoSource);
	request.processClass = ProcessClass(ProcessClass::BlobMigratorClass, ProcessClass::DBSource);
	request.priorityInfo =
	    ClusterControllerPriorityInfo(ProcessClass::GoodFit, true, ClusterControllerPriorityInfo::FitnessNotPreferred);
	request.generation = 1;
	request.distributorInterf = maybe(size, sample::distributor(size));
	request.ratekeeperInterf = maybe(size, sample::ratekeeper(size));
	request.blobManagerInterf = maybe(size, sample::blobManager(size));
	request.blobMigratorInterf = maybe(size, sample::blobMigrator(size));
	request.encryptKeyProxyInterf = maybe(size, sample::encryptKeyProxy(size));
	request.consistencyScanInterf = maybe(size, sample::consistencyScan(size));
	request.issues = packed<StringRef>(size, [](int index) { return numbered("issue", index); });
	request.incompatiblePeers = many(size, address);
	request.degraded = true;
	request.lastSeenKnobVersion = maybe(size, Version(2));
	request.knobConfigClassSet = maybe(
	    size, ConfigClassSet(many(size, [](int index) { return KeyRef(numbered("class", index)); })));
	request.requestDbInfo = true;
	request.recoveredDiskFiles = false;
	request.configBroadcastInterface = broadcasts();
	request.clusterId = maybe(size, uid(3));
	return awaiting(request, 4);
}

}

void workers() {
	each("worker", sample::worker);
	visit("controller", sample::controller());
	visit("priority", awaiting(EventLogRequest("event"_sr), 5));
	each_answer("workers", [](int size) {
		return many(size, [](int index) {
			return WorkerDetails(sample::worker(index),
			                     ProcessClass(ProcessClass::ClassType(1 + index), ProcessClass::CommandLineSource),
			                     index == 1,
			                     index != 1);
		});
	});
	visit("get_workers", awaiting(GetWorkersRequest(6), 7));
	answer("registered",
	       RegisterWorkerReply(ProcessClass(ProcessClass::StorageClass, ProcessClass::DBSource),
	                           ClusterControllerPriorityInfo(
	                               ProcessClass::BestFit, true, ClusterControllerPriorityInfo::FitnessBad)));
	each("register", registration);
	RegisterWorkerRequest classless = registration(1);
	classless.knobConfigClassSet = ConfigClassSet();
	visit("register_classless", classless);
	each("register_master", [](int size) {
		RegisterMasterRequest request;
		request.id = uid(8);
		request.mi = locality(size);
		request.logSystemConfig = sample::logSystem(size > 0 ? 1 : 0);
		request.commitProxies = many(size, sample::commitProxy);
		request.grvProxies = many(size, sample::grvProxy);
		request.resolvers = many(size, sample::resolver);
		request.recoveryCount = 9;
		request.registrationCount = 10;
		request.configuration = maybe(size, sample::configuration(size));
		request.priorCommittedLogServers = many(size, [](int index) { return uid(11 + index); });
		request.recoveryState = RecoveryState::ALL_LOGS_RECRUITED;
		request.recoveryStalled = true;
		return awaiting(request, 14);
	});
	each("update_health", [](int size) {
		UpdateWorkerHealthRequest request;
		request.address = address(4);
		request.degradedPeers = many(size, address);
		request.disconnectedPeers = many(size, [](int index) { return address(index + 1); });
		request.recoveredPeers = many(size, [](int index) { return address(index + 2); });
		return request;
	});
	visit("rejoin_log", awaiting(TLogRejoinRequest(sample::tlog(2)), 15));
	answer("log_rejoined", TLogRejoinReply(true));
	visit("backup_done", awaiting(BackupWorkerDoneRequest(uid(16), 17), 18));
	visit("get_encryption_mode", awaiting(GetEncryptionAtRestModeRequest(uid(19)), 20));
	answer("encryption_mode", GetEncryptionAtRestModeResponse(EncryptionAtRestMode::DOMAIN_AWARE));
	visit("dump_traces", awaiting(TraceBatchDumpRequest(), 21));
	visit("execute", awaiting(ExecuteRequest("command"_sr), 22));
	visit("snapshot", awaiting(WorkerSnapRequest("payload"_sr, uid(23), "storage"_sr), 24));
	LoadedPingRequest ping;
	ping.id = uid(25);
	ping.loadReply = true;
	ping.payload = "load"_sr;
	visit("loaded_ping", awaiting(ping, 26));
	LoadedReply loaded;
	loaded.payload = "reply"_sr;
	loaded.id = uid(27);
	answer("loaded", loaded);
	visit("coordination_ping", CoordinationPingMessage(uid(28), 29));
	visit("metrics_rate", SetMetricsLogRateRequest(30));
	each_answer("event", [](int size) {
		TraceEventFields fields;
		for (int index = 0; index < size; ++index) {
			fields.addField("Name" + std::to_string(index), "Value" + std::to_string(index));
		}
		return fields;
	});
	visit("last_error", awaiting(EventLogRequest(), 31));
	visit("disk_stores", awaiting(DiskStoreRequest(true), 32));
	each_answer("found_stores",
	            [](int size) { return packed<UID>(size, [](int index) { return uid(33 + index); }); });

	each("move_shard", [](int size) {
		MoveShardRequest request;
		request.shard = range(0);
		request.addresses = many(size, address);
		return awaiting(request, 36);
	});
	visit("repair_system_data", awaiting(RepairSystemDataRequest(), 37));
	each_answer("shards_split", [](int size) {
		SplitShardReply reply;
		reply.shards = many(size, range);
		return reply;
	});
	visit("split_shard", awaiting(SplitShardRequest(range(1), 38), 39));
	ProfilerRequest profile(ProfilerRequest::Type::GPROF_HEAP, ProfilerRequest::Action::RUN, 40);
	profile.outputFile = "profile.out"_sr;
	visit("profile", awaiting(profile, 41));
	each("inject_failures", [](int size) {
		SetFailureInjection request;
		request.diskFailure = maybe(size, SetFailureInjection::DiskFailureCommand{ 42.5, 43.5, 44.5 });
		request.flipBits = maybe(size, SetFailureInjection::FlipBitsCommand{ 45.5 });
		return awaiting(request, 46);
	});
}
