#include "CrustaceanStatusClient.h"
#include "CrustaceanFlow.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/CoordinationInterface.h"
#include "fdbclient/JsonBuilder.h"
#include "fdbclient/MonitorLeader.h"
#include "fdbclient/StatusClient.h"
#include "flow/genericactors.actor.h"

class CrustaceanStatusSurvey : NonCopyable {
public:
	explicit CrustaceanStatusSurvey(Reference<IClusterConnectionRecord> const& cluster) : coordinators(cluster) {
		for (auto& coordinator : coordinators.clientLeaderServers) {
			leaders.push_back(askLeader(coordinator));
		}
		for (auto& coordinator : coordinators.clientLeaderServers) {
			protocols.push_back(askProtocol(coordinator));
		}
	}

	Future<Void> answered() const {
		const int most = leaders.size() / 2 + 1;
		return (smartQuorum(leaders, most, 1.5) && smartQuorum(protocols, most, 1.5)) || delay(2.0);
	}
	bool hasQuorum() const { return quorum(leaders, leaders.size() / 2 + 1).isReady(); }

	ClientCoordinators coordinators;
	std::vector<Future<Optional<LeaderInfo>>> leaders;
	std::vector<Future<ProtocolInfoReply>> protocols;

private:
	Future<Optional<LeaderInfo>> askLeader(ClientLeaderRegInterface const& coordinator) {
		const GetLeaderRequest request(coordinators.clusterKey, UID());
		return coordinator.hostname.present()
		           ? retryGetReplyFromHostname(request,
		                                       coordinator.hostname.get(),
		                                       WLTOKEN_CLIENTLEADERREG_GETLEADER,
		                                       TaskPriority::CoordinationReply)
		           : retryBrokenPromise(coordinator.getLeader, request, TaskPriority::CoordinationReply);
	}
	static Future<ProtocolInfoReply> askProtocol(ClientLeaderRegInterface const& coordinator) {
		if (coordinator.hostname.present()) {
			return retryGetReplyFromHostname(
			    ProtocolInfoRequest{}, coordinator.hostname.get(), WLTOKEN_PROTOCOL_INFO);
		}
		RequestStream<ProtocolInfoRequest> stream{ Endpoint::wellKnown(
			{ coordinator.getLeader.getEndpoint().addresses }, WLTOKEN_PROTOCOL_INFO) };
		return retryBrokenPromise(stream, ProtocolInfoRequest{});
	}
};

struct CrustaceanStatusDesk {
	using Leader = AsyncVar<Optional<ClusterInterface>>;

	CrustaceanStatusDesk(Reference<IClusterConnectionRecord> const& cluster, Reference<Leader> const& leader)
	  : cluster(cluster), leader(leader) {}

	CrustaceanKey text(std::string text) {
		texts.push_back(std::move(text));
		return toCrustacean(StringRef(texts.back()));
	}

	Reference<IClusterConnectionRecord> cluster;
	Reference<Leader> leader;
	std::unique_ptr<CrustaceanStatusSurvey> survey;
	std::list<std::string> texts;
	ClusterInterface asked;
	StatusRequest request;
	Future<ErrorOr<StatusReply>> reply;
	StatusObject found;
	StatusObject document;
};

struct CrustaceanStatusCoordinator {
	CrustaceanKey address;
	int32_t reachable;
	int32_t hasProtocol;
	uint64_t protocol;
};
struct CrustaceanStatusTolerance {
	int32_t isSome;
	int32_t data;
	int32_t availability;
};
struct CrustaceanStatusAnswer {
	int32_t isSome;
	int64_t value;
};
struct CrustaceanStatusSubscription {
	Database db;
	Future<Void> monitor;
};

template <>
struct CrustaceanDecoded<StatusObject> {
	static StatusObject decode(uint64_t value) {
		std::unique_ptr<StatusObject> document(reinterpret_cast<StatusObject*>(value));
		return std::move(*document);
	}
};

template <class Read>
static CrustaceanStatusAnswer readable(Read read) {
	try {
		return { 1, int64_t(read()) };
	} catch (std::exception&) {
		return { 0, 0 };
	}
}

static bool hasMessages(StatusObjectReader cluster) {
	const auto& processes = cluster.at("processes").get_obj();
	return std::any_of(processes.begin(), processes.end(), [](auto const& entry) {
		StatusObjectReader process(entry.second);
		return process.has("messages") && process.last().get_array().size();
	});
}

extern "C" {
uint64_t crustacean_status_client_fetch(CrustaceanStatusDesk*, CrustaceanCompletion);
uint64_t crustacean_status_client_expire(CrustaceanStatusSubscription*, CrustaceanCompletion);

void crustacean_status_desk_drop(CrustaceanStatusDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_status_desk_survey(CrustaceanStatusDesk* desk) {
	return toOperation(guarded([&] {
		desk->survey = std::make_unique<CrustaceanStatusSurvey>(desk->cluster);
		return desk->survey->answered();
	}));
}
int32_t crustacean_status_desk_has_quorum(CrustaceanStatusDesk* desk) {
	return desk->survey->hasQuorum();
}
CrustaceanOutcome crustacean_status_desk_coordinators(CrustaceanStatusDesk* desk,
                                                      CrustaceanCollector<CrustaceanStatusCoordinator> found) {
	return attempted([&] {
		auto survey = std::move(desk->survey);
		for (size_t i = 0; i < survey->leaders.size(); i++) {
			const std::string address = survey->coordinators.clientLeaderServers[i].getAddressString();
			const bool isKnown = survey->protocols[i].isReady();
			found({ toCrustacean(StringRef(address)),
			        survey->leaders[i].isReady(),
			        isKnown,
			        isKnown ? survey->protocols[i].get().version.version() : 0 });
		}
	});
}
CrustaceanKey crustacean_status_desk_location(CrustaceanStatusDesk* desk) {
	return desk->text(desk->cluster->getLocation());
}
CrustaceanKey crustacean_status_desk_connection(CrustaceanStatusDesk* desk) {
	return desk->text(desk->cluster->getConnectionString().toString());
}
CrustaceanOperation* crustacean_status_desk_check_file(CrustaceanStatusDesk* desk) {
	return toOperation(guarded([&] { return desk->cluster->upToDate(); }));
}
CrustaceanOperation* crustacean_status_desk_read_connection(CrustaceanStatusDesk* desk) {
	return toOperation(map(guarded([&] { return desk->cluster->getStoredConnectionString(); }),
	                       [desk](ClusterConnectionString const& stored) {
		                       desk->texts.push_back(stored.toString());
		                       return Void();
	                       }));
}
CrustaceanKey crustacean_status_desk_last_text(CrustaceanStatusDesk* desk) {
	return toCrustacean(StringRef(desk->texts.back()));
}
CrustaceanKey crustacean_status_desk_leader(CrustaceanStatusDesk* desk) {
	if (!desk->leader->get().present()) {
		return { nullptr, 0 };
	}
	desk->asked = desk->leader->get().get();
	return desk->text(desk->asked.address().toString());
}
CrustaceanOperation* crustacean_status_desk_leader_changed(CrustaceanStatusDesk* desk) {
	return toOperation(desk->leader->onChange());
}
void crustacean_status_desk_ask_leader(CrustaceanStatusDesk* desk) {
	desk->reply = desk->asked.databaseStatus.tryGetReply(desk->request);
}
CrustaceanOperation* crustacean_status_desk_replied(CrustaceanStatusDesk* desk) {
	return toOperation(map(desk->reply, [desk](ErrorOr<StatusReply> const& reply) {
		if (reply.isError()) {
			return int64_t(reply.getError().code());
		}
		desk->found = reply.get().statusObj;
		return int64_t(error_code_success);
	}));
}
CrustaceanOutcome crustacean_status_desk_tolerance(CrustaceanStatusDesk* desk, CrustaceanStatusTolerance* known) {
	return attempted([&] {
		if (desk->found.count("fault_tolerance")) {
			StatusObjectReader reader(desk->found["fault_tolerance"].get_obj());
			known->isSome = reader.get("max_zone_failures_without_losing_data", known->data) &&
			                reader.get("max_zone_failures_without_losing_availability", known->availability);
		}
	});
}
void crustacean_status_desk_set_tolerance(CrustaceanStatusDesk* desk, CrustaceanStatusTolerance tolerance) {
	auto& known = desk->found["fault_tolerance"].get_obj();
	known["max_zone_failures_without_losing_data"] = tolerance.data;
	known["max_zone_failures_without_losing_availability"] = tolerance.availability;
}
CrustaceanKey crustacean_status_desk_recovery(CrustaceanStatusDesk* desk) {
	std::string name;
	return readable([&] {
		       name = StatusObjectReader(desk->found).at("recovery_state.name").get_str();
		       return 0;
	       }).isSome
	           ? desk->text(name)
	           : CrustaceanKey{ nullptr, 0 };
}
CrustaceanStatusAnswer crustacean_status_desk_database(CrustaceanStatusDesk* desk) {
	return readable([&] { return StatusObjectReader(desk->found).at("database_available").get_bool(); });
}
CrustaceanStatusAnswer crustacean_status_desk_process_messages(CrustaceanStatusDesk* desk) {
	return readable([&] { return hasMessages(desk->found); });
}
CrustaceanStatusAnswer crustacean_status_desk_data(CrustaceanStatusDesk* desk) {
	return readable([&] {
		StatusObjectReader cluster(desk->found);
		const bool isUnhealthy = cluster.has("data.state.healthy") && !cluster.last().get_bool();
		return cluster.has("data.state") ? 1 + isUnhealthy : 0;
	});
}
CrustaceanStatusAnswer crustacean_status_desk_messages(CrustaceanStatusDesk* desk) {
	return readable([&] {
		StatusObjectReader cluster(desk->found);
		return cluster.has("messages") ? cluster.last().get_array().size() : size_t(0);
	});
}
void crustacean_status_desk_keep_cluster(CrustaceanStatusDesk* desk) {
	desk->document["cluster"] = desk->found;
}
StatusObject* crustacean_status_desk_finish(CrustaceanStatusDesk* desk, CrustaceanKey client) {
	json_spirit::mValue section;
	json_spirit::read_string(toRef(client).toString(), section);
	desk->document["client"] = section;
	JSONDoc document(desk->document);
	auto& layers = document.create("cluster.layers._valid");
	if (layers.is_null()) {
		layers = false;
	}
	return new StatusObject(std::move(desk->document));
}

void crustacean_status_subscription_drop(CrustaceanStatusSubscription* subscription) {
	delete subscription;
}
double crustacean_status_subscription_longest_idle(CrustaceanStatusSubscription*) {
	return CLIENT_KNOBS->STATUS_IDLE_TIMEOUT;
}
double crustacean_status_subscription_last_used(CrustaceanStatusSubscription* subscription) {
	return subscription->db->lastStatusFetch;
}
void crustacean_status_subscription_cancel(CrustaceanStatusSubscription* subscription) {
	subscription->db->statusClusterInterface = Reference<AsyncVar<Optional<ClusterInterface>>>();
}
}

Future<StatusObject> crustaceanFetchStatus(Reference<IClusterConnectionRecord> cluster,
                                           Reference<AsyncVar<Optional<ClusterInterface>>> leader) {
	if (!g_network) {
		return network_not_setup();
	}
	return CrustaceanActor<StatusObject>::run([&](CrustaceanCompletion completion) {
		return crustacean_status_client_fetch(new CrustaceanStatusDesk(cluster, leader), completion);
	});
}

Future<Void> crustaceanExpireStatus(Database db) {
	auto subscription = std::make_unique<CrustaceanStatusSubscription>();
	subscription->db = db;
	subscription->monitor = monitorLeader<ClusterInterface>(db->getConnectionRecord(), db->statusClusterInterface);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_status_client_expire(subscription.release(), completion);
	});
}
