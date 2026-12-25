#include "CrustaceanAttendance.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "fdbserver/WaitFailure.h"

void checkOutstandingRequests(ClusterControllerData* self);

namespace {

struct Record {
	static Record& of(void* context) { return *static_cast<Record*>(context); }

	void note() const {
		const auto worker = cluster.id_worker.find(process);
		ASSERT(worker != cluster.id_worker.end());
		worker->second.reboots++;
	}

	CrustaceanReboots forget() const {
		const auto worker = cluster.id_worker.find(process);
		const bool known = worker != cluster.id_worker.end();
		return { known, known ? --worker->second.reboots : 0 };
	}

	ClusterControllerData& cluster;
	Optional<Standalone<StringRef>> process;
};

Future<Void> trackReboot(ClusterControllerData& cluster, const Optional<Standalone<StringRef>>& process) {
	const CrustaceanRegister record{
		new Record{ cluster, process },
		[](void* context) { return crustaceanAttempt([&] { Record::of(context).note(); }); },
		[](void* context) { return Record::of(context).forget(); },
		[](void* context) { checkOutstandingRequests(&Record::of(context).cluster); },
		[](void* context) { delete &Record::of(context); },
		g_network->isSimulated() ? SERVER_KNOBS->SIM_SHUTDOWN_TIMEOUT : SERVER_KNOBS->SHUTDOWN_TIMEOUT,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_track_reboot(record, completion); });
}

struct Post {
	static Post& of(void* context) { return *static_cast<Post*>(context); }

	Optional<Standalone<StringRef>> process() const { return worker.locality.processId(); }

	bool available() const {
		return IFailureMonitor::failureMonitor().getState(worker.storage.getEndpoint()).isAvailable();
	}

	CrustaceanOperation* failure() const {
		return toOperation(worker.address() == g_network->getLocalAddress()
		                       ? Future<Void>(Never())
		                       : waitFailureClient(worker.waitFailure, SERVER_KNOBS->WORKER_FAILURE_TIME));
	}

	void enter() const {
		cluster.updateWorkerList.set(process(),
		                             ProcessData(worker.locality, startingClass, worker.stableAddress()));
	}

	CrustaceanOperation* presenceChange() const {
		return toOperation(IFailureMonitor::failureMonitor().onStateEqual(worker.storage.getEndpoint(),
		                                                                  FailureStatus(available())));
	}

	void welcomeBack() const {
		cluster.ac.add(trackReboot(cluster, process()));
		checkOutstandingRequests(&cluster);
	}

	void strikeOff() const {
		WorkerInfo& failed = cluster.id_worker[process()];
		if (!failed.reply.isSet()) {
			failed.reply.send(RegisterWorkerReply(failed.details.processClass, failed.priorityInfo));
		}
		if (process() == cluster.masterProcessId) {
			cluster.masterProcessId = Optional<Key>();
		}
		TraceEvent("ClusterControllerWorkerFailed", cluster.id)
		    .detail("ProcessId", process())
		    .detail("ProcessClass", failed.details.processClass.toString())
		    .detail("Address", worker.address());
		cluster.removedDBInfoEndpoints.insert(worker.updateServerDBInfo.getEndpoint());
		cluster.id_worker.erase(process());
		cluster.updateWorkerList.set(process(), Optional<ProcessData>());
	}

	WorkerInterface worker;
	ProcessClass startingClass;
	ClusterControllerData& cluster;
};

} // namespace

Future<Void> crustaceanAttend(const WorkerInterface& worker,
                              ProcessClass startingClass,
                              ClusterControllerData* cluster) {
	const CrustaceanReignAttendant post{
		new Post{ worker, startingClass, *cluster },
		[](void* context) { return Post::of(context).failure(); },
		[](void* context) { Post::of(context).enter(); },
		[](void* context) -> int32_t { return Post::of(context).available(); },
		[](void* context) { return Post::of(context).presenceChange(); },
		[](void* context) { Post::of(context).welcomeBack(); },
		[](void* context) { Post::of(context).strikeOff(); },
		[](void* context) { delete &Post::of(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_attend(post, completion); });
}
