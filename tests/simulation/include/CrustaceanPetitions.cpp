#include "CrustaceanPetitions.h"
#include "CrustaceanIncoming.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "flow/genericactors.actor.h"

class CrustaceanSubscription : NonCopyable {
public:
	virtual ~CrustaceanSubscription() {}
	virtual bool isCurrent() const = 0;
	virtual Future<Void> change() const = 0;
	virtual void deliver() const = 0;
};

class CrustaceanPetitionAudit;
class CrustaceanAuditDesk;

extern "C" {
uint64_t crustacean_deliver_news(CrustaceanSubscription*, double patience, CrustaceanCompletion);
uint64_t crustacean_receive_audits(CrustaceanAuditDesk*, CrustaceanCompletion);
uint64_t crustacean_conduct_audit(CrustaceanPetitionAudit*, CrustaceanCompletion);
}

namespace {

constexpr double SERVER_INFO_PATIENCE = 300;
constexpr size_t CROWD = 10000;

class ClientSubscription final : public CrustaceanSubscription {
public:
	ClientSubscription(const ClusterControllerData::DBInfo& database, OpenDatabaseRequest request)
	  : database(database), request(request) {}
	bool isCurrent() const override { return database.clientInfo->get().id == request.knownClientInfoID; }
	Future<Void> change() const override { return database.clientInfo->onChange(); }
	void deliver() const override { request.reply.send(database.clientInfo->get()); }

private:
	const ClusterControllerData::DBInfo& database;
	const OpenDatabaseRequest request;
};

class ServerSubscription final : public CrustaceanSubscription {
public:
	ServerSubscription(const ClusterControllerData::DBInfo& database, UID known, ReplyPromise<ServerDBInfo> reply)
	  : database(database), known(known), reply(reply) {}
	bool isCurrent() const override { return database.serverInfo->get().id == known; }
	Future<Void> change() const override { return yieldedFuture(database.serverInfo->onChange()); }
	void deliver() const override { reply.send(database.serverInfo->get()); }

private:
	const ClusterControllerData::DBInfo& database;
	const UID known;
	const ReplyPromise<ServerDBInfo> reply;
};

Future<Void> deliverNews(CrustaceanSubscription* subscription, double patience) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_deliver_news(subscription, patience, completion);
	});
}

} // namespace

class CrustaceanPetitionAudit : NonCopyable {
public:
	CrustaceanPetitionAudit(ClusterControllerData& cluster, TriggerAuditRequest request) : cluster(cluster), request(request) {}
	~CrustaceanPetitionAudit() {
		if (!request.reply.isSet()) {
			fail(actor_cancelled());
		}
	}

	bool hasDistributor() const {
		const ServerDBInfo& info = cluster.db.serverInfo->get();
		return info.recoveryState >= RecoveryState::ACCEPTING_COMMITS && info.distributor.present();
	}

	Future<Void> change() const { return cluster.db.serverInfo->onChange(); }

	void begin() const {
		const UID distributor = cluster.db.serverInfo->get().distributor.get().id();
		if (request.cancel) {
			TraceEvent(SevVerbose, "CCCancelAuditStorageBegin", cluster.id)
			    .detail("AuditID", request.id)
			    .detail("AuditType", request.getType())
			    .detail("DDId", distributor);
		} else {
			TraceEvent(SevVerbose, "CCTriggerAuditStorageBegin", cluster.id)
			    .detail("Range", request.range)
			    .detail("AuditType", request.getType())
			    .detail("KeyValueStoreType", request.engineType.toString())
			    .detail("DDId", distributor);
		}
	}

	Future<Void> perform() {
		const TriggerAuditRequest forwarded =
		    request.cancel ? TriggerAuditRequest(request.getType(), request.id)
		                   : TriggerAuditRequest(request.getType(), request.range, request.engineType);
		return store(audit, cluster.db.serverInfo->get().distributor.get().triggerAudit.getReply(forwarded));
	}

	void conclude() const {
		if (request.cancel) {
			TraceEvent(SevVerbose, "CCCancelAuditStorageEnd", cluster.id)
			    .detail("ReturnedAuditID", audit)
			    .detail("AuditID", audit)
			    .detail("AuditType", request.getType());
			ASSERT(audit == request.id);
		} else {
			TraceEvent(SevVerbose, "CCTriggerAuditStorageEnd", cluster.id)
			    .detail("AuditID", audit)
			    .detail("Range", request.range)
			    .detail("AuditType", request.getType())
			    .detail("KeyValueStoreType", request.engineType.toString());
		}
		request.reply.send(audit);
	}

	void fail(const Error& error) const {
		if (request.cancel) {
			TraceEvent(SevInfo, "CCCancelAuditStorageFailed", cluster.id)
			    .errorUnsuppressed(error)
			    .detail("AuditID", request.id)
			    .detail("AuditType", request.getType());
			request.reply.sendError(cancel_audit_storage_failed());
		} else {
			TraceEvent(SevInfo, "CCTriggerAuditStorageFailed", cluster.id)
			    .errorUnsuppressed(error)
			    .detail("AuditID", audit)
			    .detail("Range", request.range)
			    .detail("AuditType", request.getType())
			    .detail("KeyValueStoreType", request.engineType.toString());
			request.reply.sendError(audit_storage_failed());
		}
	}

private:
	ClusterControllerData& cluster;
	const TriggerAuditRequest request;
	UID audit;
};

class CrustaceanAuditDesk : NonCopyable {
public:
	CrustaceanAuditDesk(ClusterControllerData& cluster, const ClusterControllerFullInterface& interf)
	  : cluster(cluster), interf(interf) {}

	CrustaceanOperation* next() {
		return new CrustaceanIncoming<TriggerAuditRequest>(interf.clientInterface.triggerAudit.getFuture(), request);
	}

	void acknowledge() const {
		TraceEvent(SevVerbose, "CCTriggerAuditStorageReceived", cluster.id)
		    .detail("ClusterControllerDcId", cluster.clusterControllerDcId)
		    .detail("Range", request->range)
		    .detail("AuditType", request->getType())
		    .detail("KeyValueStoreType", request->engineType.toString());
	}

	void accept() {
		ASSERT(!request->cancel || request->id.isValid());
		const auto audit = new CrustaceanPetitionAudit(cluster, std::exchange(request, {}).get());
		cluster.addActor.send(CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_conduct_audit(audit, completion); }));
	}

private:
	ClusterControllerData& cluster;
	ClusterControllerFullInterface interf;
	Optional<TriggerAuditRequest> request;
};

Future<Void> crustaceanOpenDatabase(ClusterControllerData::DBInfo* database, OpenDatabaseRequest request) {
	database->clientStatus[request.reply.getEndpoint().getPrimaryAddress()] = std::make_pair(now(), request);
	if (database->clientStatus.size() > CROWD) {
		TraceEvent(SevWarnAlways, "TooManyClientStatusEntries").suppressFor(1.0);
	}
	return deliverNews(new ClientSubscription(*database, request), SERVER_KNOBS->COORDINATOR_REGISTER_INTERVAL);
}

Future<Void> crustaceanGetServerInfo(ClusterControllerData::DBInfo* database,
                                     UID knownServerInfoID,
                                     ReplyPromise<ServerDBInfo> reply) {
	return deliverNews(new ServerSubscription(*database, knownServerInfoID, reply), SERVER_INFO_PATIENCE);
}

Future<Void> crustaceanReceiveAudits(ClusterControllerData* cluster, const ClusterControllerFullInterface& interf) {
	const auto desk = new CrustaceanAuditDesk(*cluster, interf);
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_receive_audits(desk, completion); });
}

extern "C" {
void crustacean_subscription_drop(CrustaceanSubscription* subscription) {
	delete subscription;
}
int32_t crustacean_subscription_is_current(CrustaceanSubscription* subscription) {
	return subscription->isCurrent();
}
CrustaceanOperation* crustacean_subscription_change(CrustaceanSubscription* subscription) {
	return toOperation(subscription->change());
}
void crustacean_subscription_deliver(CrustaceanSubscription* subscription) {
	subscription->deliver();
}
void crustacean_audit_desk_drop(CrustaceanAuditDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_audit_desk_request(CrustaceanAuditDesk* desk) {
	return desk->next();
}
void crustacean_audit_desk_acknowledge(CrustaceanAuditDesk* desk) {
	desk->acknowledge();
}
CrustaceanOutcome crustacean_audit_desk_accept(CrustaceanAuditDesk* desk) {
	return attempted([&] { desk->accept(); });
}
void crustacean_audit_drop(CrustaceanPetitionAudit* audit) {
	delete audit;
}
int32_t crustacean_audit_has_distributor(CrustaceanPetitionAudit* audit) {
	return audit->hasDistributor();
}
CrustaceanOperation* crustacean_audit_change(CrustaceanPetitionAudit* audit) {
	return toOperation(audit->change());
}
void crustacean_audit_begin(CrustaceanPetitionAudit* audit) {
	audit->begin();
}
CrustaceanOperation* crustacean_audit_perform(CrustaceanPetitionAudit* audit) {
	return toOperation(guarded([&] { return audit->perform(); }));
}
CrustaceanOutcome crustacean_audit_conclude(CrustaceanPetitionAudit* audit) {
	return attempted([&] { audit->conclude(); });
}
void crustacean_audit_fail(CrustaceanPetitionAudit* audit, CrustaceanOutcome fault) {
	audit->fail(toError(fault));
}
}
