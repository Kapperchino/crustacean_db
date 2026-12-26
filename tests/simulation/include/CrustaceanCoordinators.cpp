#include "CrustaceanCoordinators.h"
#include "CrustaceanMessages.h"
#include "fdbserver/ConfigBroadcaster.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanRank {
	uint8_t fitness, excluded, region;
};

struct CrustaceanLag {
	double longest;
	int32_t constant;
};

struct CrustaceanCampaignSettings {
	CrustaceanLag lag;
	double remoteWait, unfitWait, polling, heartbeat;
	int32_t connected;
};

struct CrustaceanCoordinators {
	ServerCoordinators coordinators;
};

struct CrustaceanAmbition {
	Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
	Reference<AsyncVar<Value>> leader;
	Reference<IClusterConnectionRecord> record;
};

extern "C" {
uint64_t crustacean_campaign_run(CrustaceanCoordinators*,
                                 CrustaceanAmbition*,
                                 CrustaceanKey information,
                                 CrustaceanCampaignSettings,
                                 CrustaceanCompletion);
const CrustaceanMovableState* crustacean_state_open(CrustaceanCoordinators*, CrustaceanLag, double conflictInterval);
void crustacean_state_close(const CrustaceanMovableState*);
uint64_t crustacean_state_read(const CrustaceanMovableState*, CrustaceanCompletion);
uint64_t crustacean_state_conflict(const CrustaceanMovableState*, CrustaceanCompletion);
uint64_t crustacean_state_replace(const CrustaceanMovableState*, CrustaceanKey value, CrustaceanCompletion);
uint64_t crustacean_state_relocate(const CrustaceanMovableState*, CrustaceanKey connection, CrustaceanCompletion);
uint64_t crustacean_shelf_rename(OnDemandStore*,
                                 CrustaceanKey oldClusterKey,
                                 CrustaceanKey newClusterKey,
                                 CrustaceanCompletion);
}

namespace {

CrustaceanLag lag() {
	return { SERVER_KNOBS->BUGGIFIED_EVENTUAL_CONSISTENCY, SERVER_KNOBS->BUGGIFY_ALL_COORDINATION };
}
template <class T>
T fromContents(CrustaceanKey contents) {
	return BinaryReader::fromStringRef<T>(toRef(contents), AssumeVersion(defaultProtocolVersion));
}

template <class Request>
Future<REPLY_TYPE(Request)> asked(const RequestStream<Request>& stream,
                                  const Optional<Hostname>& hostname,
                                  WellKnownEndpoints token,
                                  const Request& request) {
	return hostname.present() ? retryGetReplyFromHostname(request, hostname.get(), token)
	                          : retryBrokenPromise(stream, request);
}
template <class Request>
Future<REPLY_TYPE(Request)> asked(const RequestStream<Request>& stream,
                                  const Optional<Hostname>& hostname,
                                  WellKnownEndpoints token,
                                  const Request& request,
                                  TaskPriority priority) {
	return hostname.present() ? retryGetReplyFromHostname(request, hostname.get(), token, priority)
	                          : retryBrokenPromise(stream, request, priority);
}
template <class T>
CrustaceanOperation* answered(const Future<T>& reply) {
	return toOperation(Future<Value>(map(reply, [](const T& answer) { return toContents(answer); })));
}

}

CrustaceanCoordinatedState::CrustaceanCoordinatedState(const ServerCoordinators& coordinators)
  : state(crustacean_state_open(new CrustaceanCoordinators{ coordinators },
                                lag(),
                                SERVER_KNOBS->COORDINATED_STATE_ONCONFLICT_POLL_INTERVAL)) {}
CrustaceanCoordinatedState::~CrustaceanCoordinatedState() {
	crustacean_state_close(state);
}
Future<Value> CrustaceanCoordinatedState::read() {
	return CrustaceanActor<Value>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_state_read(state, completion); });
}
Future<Void> CrustaceanCoordinatedState::onConflict() {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_state_conflict(state, completion); });
}
Future<Void> CrustaceanCoordinatedState::setExclusive(ValueRef value) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_state_replace(state, toCrustacean(value), completion); });
}
Future<Void> CrustaceanCoordinatedState::move(const ClusterConnectionString& connection) {
	const std::string text = connection.toString();
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_state_relocate(state, toCrustacean(StringRef(text)), completion);
	});
}

Future<Void> crustaceanCampaign(const ServerCoordinators& coordinators,
                                ValueRef proposedLeader,
                                Reference<AsyncVar<Value>> outLeader,
                                bool hasConnected,
                                Reference<AsyncVar<ClusterControllerPriorityInfo>> priority) {
	const CrustaceanCampaignSettings settings{ lag(),
		                                       SERVER_KNOBS->WAIT_FOR_GOOD_REMOTE_RECRUITMENT_DELAY,
		                                       SERVER_KNOBS->WAIT_FOR_GOOD_RECRUITMENT_DELAY,
		                                       SERVER_KNOBS->POLLING_FREQUENCY,
		                                       SERVER_KNOBS->HEARTBEAT_FREQUENCY,
		                                       hasConnected };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_campaign_run(new CrustaceanCoordinators{ coordinators },
		                               new CrustaceanAmbition{ priority, outLeader, coordinators.ccr },
		                               toCrustacean(proposedLeader),
		                               settings,
		                               completion);
	});
}

Future<Void> crustaceanRename(OnDemandStore* store, KeyRef oldClusterKey, KeyRef newClusterKey) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_shelf_rename(store, toCrustacean(oldClusterKey), toCrustacean(newClusterKey), completion);
	});
}

extern "C" {

void crustacean_coordinators_drop(CrustaceanCoordinators* self) {
	delete self;
}
size_t crustacean_coordinators_count(const CrustaceanCoordinators* self) {
	return self->coordinators.stateServers.size();
}
CrustaceanOperation* crustacean_coordinators_read(const CrustaceanCoordinators* self,
                                                  size_t coordinator,
                                                  CrustaceanKey generation,
                                                  CrustaceanAsked** kept) {
	const GenerationRegInterface& server = self->coordinators.stateServers[coordinator];
	auto* held = new CrustaceanAskedOf<GenerationRegReadRequest>(
	    GenerationRegReadRequest(self->coordinators.clusterKey, fromContents<UniqueGeneration>(generation)));
	*kept = held;
	return answered(asked(server.read, server.hostname, WLTOKEN_GENERATIONREG_READ, held->request));
}
CrustaceanOperation* crustacean_coordinators_write(const CrustaceanCoordinators* self,
                                                   size_t coordinator,
                                                   CrustaceanKey generation,
                                                   CrustaceanKey value,
                                                   CrustaceanAsked** kept) {
	const GenerationRegInterface& server = self->coordinators.stateServers[coordinator];
	auto* held = new CrustaceanAskedOf<GenerationRegWriteRequest>(
	    GenerationRegWriteRequest(KeyValueRef(self->coordinators.clusterKey, toRef(value)),
	                              fromContents<UniqueGeneration>(generation)));
	*kept = held;
	return answered(asked(server.write, server.hostname, WLTOKEN_GENERATIONREG_WRITE, held->request));
}
CrustaceanOperation* crustacean_coordinators_stand(const CrustaceanCoordinators* self,
                                                   size_t coordinator,
                                                   CrustaceanKey candidate,
                                                   CrustaceanCoordinationId known,
                                                   CrustaceanCoordinationId previous) {
	const LeaderElectionRegInterface& server = self->coordinators.leaderElectionServers[coordinator];
	return answered(asked(server.candidacy,
	                      server.hostname,
	                      WLTOKEN_LEADERELECTIONREG_CANDIDACY,
	                      CandidacyRequest(self->coordinators.clusterKey,
	                                       fromContents<LeaderInfo>(candidate),
	                                       toUID(known),
	                                       toUID(previous)),
	                      TaskPriority::CoordinationReply));
}
CrustaceanOperation* crustacean_coordinators_pulse(const CrustaceanCoordinators* self,
                                                   size_t coordinator,
                                                   CrustaceanKey leader,
                                                   CrustaceanCoordinationId previous) {
	const LeaderElectionRegInterface& server = self->coordinators.leaderElectionServers[coordinator];
	return answered(
	    asked(server.leaderHeartbeat,
	          server.hostname,
	          WLTOKEN_LEADERELECTIONREG_LEADERHEARTBEAT,
	          LeaderHeartbeatRequest(self->coordinators.clusterKey, fromContents<LeaderInfo>(leader), toUID(previous)),
	          TaskPriority::CoordinationReply));
}
CrustaceanOperation* crustacean_coordinators_forward(const CrustaceanCoordinators* self,
                                                     size_t coordinator,
                                                     CrustaceanKey connection) {
	const LeaderElectionRegInterface& server = self->coordinators.leaderElectionServers[coordinator];
	return toOperation(asked(server.forward,
	                         server.hostname,
	                         WLTOKEN_LEADERELECTIONREG_FORWARD,
	                         ForwardRequest(self->coordinators.clusterKey, Value(toRef(connection)))));
}
Value* crustacean_coordinators_address(const CrustaceanCoordinators* self, size_t coordinator) {
	return new Value(self->coordinators.leaderElectionServers[coordinator]
	                     .candidacy.getEndpoint()
	                     .getPrimaryAddress()
	                     .toString());
}
CrustaceanOperation* crustacean_coordinators_lock_configuration(const CrustaceanCoordinators* self) {
	return toOperation(ConfigBroadcaster::lockConfigNodes(self->coordinators));
}
Value* crustacean_coordinators_connection(const CrustaceanCoordinators* self) {
	return new Value(self->coordinators.ccr->getConnectionString().toString());
}
CrustaceanOutcome crustacean_coordinators_elsewhere(CrustaceanKey connection) {
	return attempted([&]() {
		const ClusterConnectionString parsed(toRef(connection).toString());
		return new CrustaceanCoordinators{ ServerCoordinators(makeReference<ClusterConnectionMemoryRecord>(parsed)) };
	});
}

void crustacean_ambition_drop(CrustaceanAmbition* ambition) {
	delete ambition;
}
CrustaceanRank crustacean_ambition_rank(const CrustaceanAmbition* ambition) {
	const ClusterControllerPriorityInfo& info = ambition->priority->get();
	return { info.processClassFitness, info.isExcluded, info.dcFitness };
}
CrustaceanOperation* crustacean_ambition_next_rank(const CrustaceanAmbition* ambition) {
	return toOperation(ambition->priority->onChange());
}
void crustacean_ambition_announce(const CrustaceanAmbition* ambition, CrustaceanKey leader) {
	ambition->leader->set(Value(toRef(leader)));
}
Value* crustacean_ambition_record_name(const CrustaceanAmbition* ambition) {
	return new Value(ambition->record->toString());
}
void crustacean_ambition_note_connected(const CrustaceanAmbition* ambition) {
	ambition->record->notifyConnected();
}
CrustaceanOperation* crustacean_ambition_adopt(const CrustaceanAmbition* ambition, CrustaceanKey connection) {
	return toOperation(guarded([&]() {
		auto record = ambition->record;
		return map(record->setAndPersistConnectionString(ClusterConnectionString(toRef(connection).toString())),
		           [record](const Void& done) {
			           TraceEvent("LeaderForwarding")
			               .detail("ConnStr", record->getConnectionString().toString())
			               .trackLatest("LeaderForwarding");
			           return done;
		           });
	}));
}
}
