#include "fdbclient/ProcessInterface.h"
#include "fdbrpc/FlowProcess.actor.h"
#include "fdbserver/NetworkTest.h"
#include "fdbserver/RemoteIKeyValueStore.actor.h"
#include "fdbserver/TesterInterface.actor.h"

#include "../harness.h"
#include "areas.h"

void testing() {
	visit("check", reply<CheckReply>(1));
	answer("checked", CheckReply{ true });
	visit("get_metrics", reply<std::vector<PerfMetric>>(2));
	each_answer("metrics", [](int size) {
		return many(size, [](int index) {
			return PerfMetric("metric" + std::to_string(index), 3.5 + index, Averaged{ index != 1 }, "%.2f");
		});
	});
	WorkloadInterface workload;
	open(workload.setup, 4);
	open(workload.start, 5);
	open(workload.check, 6);
	open(workload.metrics, 7);
	open(workload.stop, 8);
	visit("workload", workload);
	each("start_workload", [](int size) {
		WorkloadRequest request;
		request.title = "title"_sr;
		request.timeout = 9;
		request.databasePingDelay = 10.5;
		request.sharedRandomNumber = 11;
		request.useDatabase = true;
		request.runFailureWorkloads = false;
		request.defaultTenant = maybe(size, TenantNameRef("tenant"_sr));
		for (int index = 0; index < size; ++index) {
			request.options.push_back(request.arena, rows(request.arena, index));
		}
		request.rangesToCheck = many(size, range);
		request.clientId = 12;
		request.clientCount = 13;
		request.disabledFailureInjectionWorkloads =
		    many(size, [](int index) { return "Workload" + std::to_string(index); });
		return awaiting(request, 14);
	});
	visit("network", awaiting(NetworkTestRequest("key"_sr, 15), 16));
	answer("network_answer", NetworkTestReply(Value("value"_sr)));
	visit("network_stream", awaiting(NetworkTestStreamingRequest(), 17));
	each_answer("network_part", [](int size) {
		NetworkTestStreamingReply reply(18);
		reply.acknowledgeToken = maybe(size, uid(19));
		reply.sequence = 20;
		return reply;
	});
}

void lineage() {
	ProcessInterface process;
	open(process.actorLineage, 1);
	answer("process", process);
	visit("get_process", awaiting(GetProcessInterfaceRequest(), 2));
	ActorLineageRequest request;
	request.waitStateStart = WaitState::Network;
	request.waitStateEnd = WaitState::Running;
	request.timeStart = 3;
	request.timeEnd = 4;
	visit("get_lineage", awaiting(request, 5));
	each_answer("lineage", [](int size) {
		ActorLineageReply reply;
		reply.samples = many(size, [](int index) {
			SerializedSample sample;
			sample.time = 6.5 + index;
			for (int state = 0; state < index; ++state) {
				sample.data[WaitState(state)] = "sample" + std::to_string(state);
			}
			return sample;
		});
		return reply;
	});
}

void remote() {
	FlowProcessInterface child;
	open(child.registerProcess, 1);
	visit("child", child);
	FlowProcessRegistrationRequest registration;
	registration.flowProcessInterface = "interface"_sr;
	visit("register_child", registration);
	RemoteKVSProcessInterface process;
	open(process.getProcessInterface, 2);
	open(process.openKVStore, 3);
	answer("process", process);
	visit("get_process", awaiting(GetRemoteKVSProcessInterfaceRequest(), 4));
	OpenKVStoreRequest opening;
	opening.storeType = KeyValueStoreType::SSD_BTREE_V2;
	opening.filename = "storage.sqlite";
	opening.logID = uid(5);
	opening.memoryLimit = 6;
	opening.checkChecksums = true;
	opening.checkIntegrity = false;
	visit("open", awaiting(opening, 7));
	IKVSInterface store;
	open(store.getValue, 8);
	open(store.set, 9);
	open(store.clear, 10);
	open(store.commit, 11);
	open(store.readValuePrefix, 12);
	open(store.readRange, 13);
	open(store.getStorageBytes, 14);
	open(store.getError, 15);
	open(store.onClosed, 16);
	open(store.dispose, 17);
	open(store.close, 18);
	store.uniqueID = uid(19);
	answer("store", store);
	each("get", [](int size) {
		IKVSGetValueRequest request;
		request.key = "key"_sr;
		request.options = maybe(size, options());
		return awaiting(request, 20);
	});
	answer("absent", Optional<Value>());
	answer("present", Optional<Value>("value"_sr));
	IKVSSetRequest set;
	set.keyValue = KeyValueRef("key"_sr, "value"_sr);
	visit("set", awaiting(set, 21));
	IKVSClearRequest clear;
	clear.range = kept(range(0));
	visit("clear", awaiting(clear, 22));
	IKVSCommitRequest commit;
	commit.sequential = true;
	visit("commit", awaiting(commit, 23));
	answer("committed", IKVSCommitReply(StorageBytes(24, 25, 26, 27)));
	each("read_prefix", [](int size) {
		IKVSReadValuePrefixRequest request;
		request.key = "key"_sr;
		request.maxLength = 28;
		request.options = maybe(size, options());
		return awaiting(request, 29);
	});
	each("read_range", [](int size) {
		IKVSReadRangeRequest request;
		request.keys = kept(range(1));
		request.rowLimit = 30;
		request.byteLimit = 31;
		request.options = maybe(size, options());
		return awaiting(request, 32);
	});
	each_answer("range", [](int size) {
		IKVSReadRangeReply reply;
		reply.data = VectorRef<KeyValueRef, VecSerStrategy::String>(rows(reply.arena, size));
		reply.more = true;
		reply.readThrough = maybe(size, KeyRef("through"_sr));
		reply.readToBegin = size == 1;
		reply.readThroughEnd = size != 1;
		return reply;
	});
	visit("get_storage_bytes", awaiting(IKVSGetStorageByteRequest(), 33));
	answer("storage_bytes", StorageBytes(34, 35, 36, 37));
	visit("get_error", awaiting(IKVSGetErrorRequest(), 38));
	visit("on_closed", awaiting(IKVSOnClosedRequest(), 39));
	visit("dispose", IKVSDisposeRequest());
	visit("close", IKVSCloseRequest());
}
