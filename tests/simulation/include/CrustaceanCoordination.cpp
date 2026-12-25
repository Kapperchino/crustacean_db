#include "CrustaceanCoordination.h"
#include "fdbclient/MonitorLeader.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanBulletin {
	CrustaceanCoordinationId id;
	int32_t redirection;
};

struct CrustaceanChamberSettings {
	double shortestWait, longestWait, growth, polling, clearingTime, contactPatience, visitInterval, forwardPatience;
	int32_t crowdLimit, usualCrowd, anyCluster;
};

struct CrustaceanCoordinatorOffice {
	UID id;
	Reference<IClusterConnectionRecord> record;
};

struct CrustaceanContacts {
	Key key;
	std::vector<Hostname> hostnames;
	std::vector<NetworkAddress> coordinators;
};

struct CrustaceanPursuit {
	Future<Void> pursuit;
};

struct CrustaceanAudience {
	ClientData clients;
	Reference<AsyncVar<Optional<LeaderInfo>>> leader = makeReference<AsyncVar<Optional<LeaderInfo>>>();
};

extern "C" {
uint64_t crustacean_registry_serve(OnDemandStore*,
                                   CrustaceanOperation* reads,
                                   CrustaceanOperation* writes,
                                   CrustaceanCompletion);
uint64_t crustacean_chamber_serve(CrustaceanCoordinatorOffice*,
                                  OnDemandStore*,
                                  CrustaceanDoors,
                                  CrustaceanChamberSettings,
                                  CrustaceanCompletion);
}

namespace {

class Guest : public CrustaceanResponder {
public:
	virtual CrustaceanContacts contacts() const = 0;
};

class Visitor final : public Guest {
public:
	explicit Visitor(const OpenDatabaseCoordRequest& request) : request(request) {}

	CrustaceanContacts contacts() const override {
		return { request.clusterKey, request.hostnames, request.coordinators };
	}
	void send(StringRef) override { fail(internal_error()); }
	void fail(Error error) override { request.reply.sendError(error); }

	void inform(const CachedSerialization<ClientDBInfo>& info) const { request.reply.send(info); }
	void enter(ClientData& clients) const {
		if (isExternal()) {
			clients.clientStatusInfoMap[address()] =
			    ClientStatusInfo(request.traceLogGroup, request.supportedVersions, request.issues);
		}
	}
	void leave(ClientData& clients) const {
		if (isExternal()) {
			clients.clientStatusInfoMap.erase(address());
		}
	}

private:
	bool isExternal() const { return request.supportedVersions.size() > 0 && !request.internal; }
	NetworkAddress address() const { return request.reply.getEndpoint().getPrimaryAddress(); }

	OpenDatabaseCoordRequest request;
};

class Inquirer final : public Guest {
public:
	explicit Inquirer(const ElectionResultRequest& request) : request(request), reply(request.reply) {}

	CrustaceanContacts contacts() const override { return { request.key, request.hostnames, request.coordinators }; }
	void send(StringRef answer) override { reply.send(answer); }
	void fail(Error error) override { reply.fail(error); }

private:
	ElectionResultRequest request;
	CrustaceanReplyTo<Optional<LeaderInfo>> reply;
};

Value senderOf(const Endpoint& endpoint) {
	return Value(endpoint.getPrimaryAddress().toString());
}
CachedSerialization<ClientDBInfo> redirection(const CrustaceanCoordinationId& bulletin, CrustaceanKey connection) {
	ClientDBInfo info;
	info.id = toUID(bulletin);
	info.forward = Value(toRef(connection));
	return CachedSerialization<ClientDBInfo>(info);
}

CrustaceanLetter translate(const GenerationRegReadRequest& request) {
	return { toContents(request.key, request.gen, senderOf(request.reply.getEndpoint())), replyTo(request.reply) };
}
CrustaceanLetter translate(const GenerationRegWriteRequest& request) {
	return { toContents(request.kv.key, request.kv.value, request.gen, senderOf(request.reply.getEndpoint())),
		     replyTo(request.reply) };
}
CrustaceanLetter translate(const CheckDescriptorMutableRequest& request) {
	return { Value(), replyTo(request.reply) };
}
CrustaceanLetter translate(const OpenDatabaseCoordRequest& request) {
	return { toContents(request.clusterKey, request.knownClientInfoID), new Visitor(request) };
}
CrustaceanLetter translate(const ElectionResultRequest& request) {
	return { toContents(request.key, request.knownLeader), new Inquirer(request) };
}
CrustaceanLetter translate(const GetLeaderRequest& request) {
	return { toContents(request.key, request.knownLeader), replyTo(request.reply) };
}
CrustaceanLetter translate(const CandidacyRequest& request) {
	return { toContents(request.key, request.myInfo, request.knownLeader, request.prevChangeID),
		     replyTo(request.reply) };
}
CrustaceanLetter translate(const LeaderHeartbeatRequest& request) {
	return { toContents(request.key, request.myInfo, request.prevChangeID), replyTo(request.reply) };
}
CrustaceanLetter translate(const ForwardRequest& request) {
	return { toContents(request.key, request.conn), replyTo(request.reply) };
}

template <class Requests>
CrustaceanOperation* door(const Requests& requests) {
	return toListener(requests.getFuture(), [](const auto& request) { return translate(request); });
}

}

Future<Void> crustaceanRegistry(const GenerationRegInterface& registers, OnDemandStore* store) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_registry_serve(store, door(registers.read), door(registers.write), completion);
	});
}

Future<Void> crustaceanChamber(const LeaderElectionRegInterface& elections,
                               OnDemandStore* store,
                               UID id,
                               Reference<IClusterConnectionRecord> record) {
	const std::array doors{ door(elections.checkDescriptorMutable), door(elections.openDatabase),
		                    door(elections.electionResult),         door(elections.getLeader),
		                    door(elections.candidacy),              door(elections.leaderHeartbeat),
		                    door(elections.forward) };
	const CrustaceanChamberSettings settings{ SERVER_KNOBS->CANDIDATE_MIN_DELAY,
		                                      SERVER_KNOBS->CANDIDATE_MAX_DELAY,
		                                      SERVER_KNOBS->CANDIDATE_GROWTH_RATE,
		                                      SERVER_KNOBS->POLLING_FREQUENCY,
		                                      SERVER_KNOBS->NOTIFICATION_FULL_CLEAR_TIME,
		                                      SERVER_KNOBS->COORDINATOR_LEADER_CONNECTION_TIMEOUT,
		                                      SERVER_KNOBS->CLIENT_REGISTER_INTERVAL,
		                                      SERVER_KNOBS->FORWARD_REQUEST_TOO_OLD,
		                                      SERVER_KNOBS->MAX_NOTIFICATIONS,
		                                      SERVER_KNOBS->MIN_NOTIFICATIONS,
		                                      SERVER_KNOBS->ENABLE_CROSS_CLUSTER_SUPPORT };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_chamber_serve(
		    new CrustaceanCoordinatorOffice{ id, record }, store, { doors.data(), doors.size() }, settings, completion);
	});
}

extern "C" {

int32_t crustacean_shelf_exists(const OnDemandStore* store) {
	return store->exists();
}
CrustaceanOperation* crustacean_shelf_read(OnDemandStore* store, CrustaceanKey key) {
	return toOperation(guarded([&]() { return (*store)->readValue(toRef(key)); }));
}
CrustaceanOperation* crustacean_shelf_scan(OnDemandStore* store, CrustaceanSpan range) {
	return toOperation(guarded([&]() {
		return map((*store)->readRange(KeyRangeRef(toRef(range.begin), toRef(range.end))), [](const RangeResult& rows) {
			BinaryWriter writer(Unversioned());
			writer << rows.size();
			for (const KeyValueRef& row : rows) {
				writer << row.key << row.value;
			}
			return writer.toValue();
		});
	}));
}
CrustaceanOutcome crustacean_shelf_set(OnDemandStore* store, CrustaceanKey key, CrustaceanKey value) {
	return attempted([&]() { (*store)->set(KeyValueRef(toRef(key), toRef(value))); });
}
CrustaceanOutcome crustacean_shelf_clear(OnDemandStore* store, CrustaceanKey key) {
	return attempted([&]() { (*store)->clear(singleKeyRange(toRef(key))); });
}
CrustaceanOutcome crustacean_shelf_clear_range(OnDemandStore* store, CrustaceanSpan range) {
	return attempted([&]() { (*store)->clear(KeyRangeRef(toRef(range.begin), toRef(range.end))); });
}
CrustaceanOperation* crustacean_shelf_commit(OnDemandStore* store) {
	return toOperation(guarded([&]() { return (*store)->commit(); }));
}
CrustaceanOperation* crustacean_shelf_failure(OnDemandStore* store) {
	return toOperation(guarded([&]() { return (*store)->getError(); }));
}

CrustaceanCoordinationId crustacean_fresh_identity() {
	return toIdentity(deterministicRandom()->randomUniqueID());
}
CrustaceanOutcome crustacean_connection_normalize(CrustaceanKey connection) {
	return attempted([&]() { return new Value(ClusterConnectionString(toRef(connection).toString()).toString()); });
}

void crustacean_office_drop(CrustaceanCoordinatorOffice* office) {
	delete office;
}
Value* crustacean_office_connection(const CrustaceanCoordinatorOffice* office) {
	return new Value(office->record->getConnectionString().toString());
}
Value* crustacean_office_cluster_name(const CrustaceanCoordinatorOffice* office) {
	return new Value(office->record->getConnectionString().clusterKeyName());
}
Value* crustacean_office_cluster_key(const CrustaceanCoordinatorOffice* office) {
	return new Value(office->record->getConnectionString().clusterKey());
}
void crustacean_office_take_role(const CrustaceanCoordinatorOffice* office) {
	startRole(Role::COORDINATOR, office->id, UID());
}
CrustaceanOperation* crustacean_office_keep_role(const CrustaceanCoordinatorOffice* office) {
	return toOperation(traceRole(Role::COORDINATOR, office->id));
}
void crustacean_office_leave_role(const CrustaceanCoordinatorOffice* office, CrustaceanOutcome outcome) {
	if (outcome.state == CrustaceanState::Failed) {
		Error error = toError(outcome);
		endRole(Role::COORDINATOR, office->id, error.what(), error.code() == error_code_actor_cancelled, error);
	} else {
		endRole(Role::COORDINATOR, office->id, "Coordinator changed");
	}
}

CrustaceanAudience* crustacean_audience_open() {
	return new CrustaceanAudience();
}
void crustacean_audience_drop(CrustaceanAudience* audience) {
	delete audience;
}
CrustaceanPursuit* crustacean_audience_pursue(CrustaceanAudience* audience, const CrustaceanContacts* contacts) {
	return new CrustaceanPursuit{ monitorLeaderAndGetClientInfo(
		contacts->key, contacts->hostnames, contacts->coordinators, &audience->clients, audience->leader) };
}
void crustacean_audience_admit(CrustaceanAudience* audience, const CrustaceanResponder* visitor) {
	static_cast<const Visitor*>(visitor)->enter(audience->clients);
}
void crustacean_audience_dismiss(CrustaceanAudience* audience, const CrustaceanResponder* visitor) {
	static_cast<const Visitor*>(visitor)->leave(audience->clients);
}
void crustacean_audience_inform(const CrustaceanAudience* audience, const CrustaceanResponder* visitor) {
	static_cast<const Visitor*>(visitor)->inform(audience->clients.clientInfo->get());
}
CrustaceanBulletin crustacean_audience_bulletin(const CrustaceanAudience* audience) {
	const ClientDBInfo& info = audience->clients.clientInfo->get().read();
	return { { info.id.first(), info.id.second() }, info.forward.present() };
}
CrustaceanOperation* crustacean_audience_next_bulletin(const CrustaceanAudience* audience) {
	return toOperation(yieldedFuture(audience->clients.clientInfo->onChange()));
}
void crustacean_audience_redirect(CrustaceanAudience* audience, CrustaceanCoordinationId bulletin, CrustaceanKey connection) {
	audience->clients.clientInfo->set(redirection(bulletin, connection));
}
Value* crustacean_audience_leader(const CrustaceanAudience* audience) {
	return new Value(toContents(audience->leader->get()));
}
CrustaceanOperation* crustacean_audience_next_leader(const CrustaceanAudience* audience) {
	return toOperation(yieldedFuture(audience->leader->onChange()));
}
void crustacean_pursuit_drop(CrustaceanPursuit* pursuit) {
	delete pursuit;
}

CrustaceanContacts* crustacean_contacts_of(const CrustaceanResponder* guest) {
	return new CrustaceanContacts(static_cast<const Guest*>(guest)->contacts());
}
Value* crustacean_contacts_coordinators(const CrustaceanContacts* contacts) {
	return new Value(describeList(contacts->coordinators, contacts->coordinators.size()));
}
void crustacean_contacts_drop(CrustaceanContacts* contacts) {
	delete contacts;
}
void crustacean_visitor_redirect(const CrustaceanResponder* visitor, CrustaceanCoordinationId bulletin, CrustaceanKey connection) {
	static_cast<const Visitor*>(visitor)->inform(redirection(bulletin, connection));
}
}
