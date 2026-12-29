#include "CrustaceanRestoreWorker.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/Knobs.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbrpc/simulator.h"

enum class CrustaceanWorkerTopic : int32_t { Heartbeat, Recruit, Terminate };

struct CrustaceanOffer {
	CrustaceanTitle title;
	int32_t position;
};
struct CrustaceanCandidateView {
	CrustaceanBackupUid id;
	DatabaseContext* database;
	Standalone<StringRef>* interface;
	int64_t rowLimit;
};

struct CrustaceanWorkerLetter : NonCopyable {
	using Request = std::variant<RestoreSimpleRequest, RestoreRecruitRoleRequest>;

	CrustaceanWorkerLetter(size_t place, Request request)
	  : topic(CrustaceanWorkerTopic(place)), request(std::move(request)) {}

	const RestoreRecruitRoleRequest& invitation() const { return std::get<RestoreRecruitRoleRequest>(request); }

	const CrustaceanWorkerTopic topic;
	const Request request;
};

extern "C" uint64_t crustacean_restore_work(CrustaceanBarracks* barracks,
                                            CrustaceanBackupUid id,
                                            DatabaseContext* database,
                                            CrustaceanWorkerKnobs knobs,
                                            CrustaceanCompletion completion);

Future<Void> crustaceanRestoreWorker(const Database& database) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		CrustaceanBarracks* barracks = new CrustaceanBarracks(database);
		return crustacean_restore_work(
		    barracks, toCrustacean(barracks->mine.id()), toCrustacean(database), {}, completion);
	});
}

static void announceTokens(const RestoreLoaderInterface& recruited) {
	DUMPTOKEN(recruited.heartbeat);
	DUMPTOKEN(recruited.updateRestoreSysInfo);
	DUMPTOKEN(recruited.initVersionBatch);
	DUMPTOKEN(recruited.loadFile);
	DUMPTOKEN(recruited.sendMutations);
	DUMPTOKEN(recruited.initVersionBatch);
	DUMPTOKEN(recruited.finishVersionBatch);
	DUMPTOKEN(recruited.collectRestoreRoleInterfaces);
	DUMPTOKEN(recruited.finishRestore);
}
static void announceTokens(const RestoreApplierInterface& recruited) {
	DUMPTOKEN(recruited.heartbeat);
	DUMPTOKEN(recruited.sendMutationVector);
	DUMPTOKEN(recruited.applyToDB);
	DUMPTOKEN(recruited.initVersionBatch);
	DUMPTOKEN(recruited.collectRestoreRoleInterfaces);
	DUMPTOKEN(recruited.finishRestore);
}

static CrustaceanTitle toTitle(RestoreRole role) {
	switch (role) {
	case RestoreRole::Loader:
		return CrustaceanTitle::Loader;
	case RestoreRole::Applier:
		return CrustaceanTitle::Applier;
	default:
		return CrustaceanTitle::Controller;
	}
}

extern "C" {
void crustacean_barracks_release(CrustaceanBarracks* barracks) {
	delete barracks;
}
void crustacean_barracks_protect(const CrustaceanBarracks* barracks) {
	if (g_network->isSimulated()) {
		ISimulator::ProcessInfo* process = g_simulator->getProcessByAddress(barracks->mine.address());
		auto addresses = process->addresses;
		g_simulator->protectedAddresses.insert(addresses.address);
		if (addresses.secondaryAddress.present()) {
			g_simulator->protectedAddresses.insert(addresses.secondaryAddress.get());
		}
		TraceEvent("ProtectRestoreWorker")
		    .detail("Address", addresses.toString())
		    .detail("IsReliable", process->isReliable())
		    .detail("ReliableInfo", process->getReliableInfo())
		    .backtrace();
		ASSERT(process->isReliable());
	}
}
CrustaceanCandidateView crustacean_barracks_candidate(const CrustaceanBarracks* barracks) {
	return { toCrustacean(barracks->mine.id()),
		     toCrustacean(barracks->database),
		     new Standalone<StringRef>(restoreWorkerInterfaceValue(barracks->mine)),
		     CLIENT_KNOBS->TOO_MANY };
}
void crustacean_barracks_expect_leader(CrustaceanBarracks* barracks) {
	barracks->leader = RestoreWorkerInterface();
}
CrustaceanOutcome crustacean_barracks_recognize(CrustaceanBarracks* barracks,
                                                CrustaceanKey stored,
                                                CrustaceanBackupUid* leader) {
	return attempted([&] {
		barracks->leader = decodeRestoreWorkerInterfaceValue(toRef(stored));
		*leader = toCrustacean(barracks->leader.id());
	});
}
CrustaceanOutcome crustacean_barracks_enlist(CrustaceanBarracks* barracks, CrustaceanKey stored) {
	return attempted([&] {
		RestoreWorkerInterface worker = decodeRestoreWorkerInterfaceValue(toRef(stored));
		barracks->workers.emplace(worker.id(), worker);
	});
}
CrustaceanErrands* crustacean_barracks_greet(const CrustaceanBarracks* barracks) {
	return toErrands(&RestoreWorkerInterface::heartbeat,
	               barracks->workers,
	               requestsTo<RestoreSimpleRequest>(barracks->workers, []() { return RestoreSimpleRequest(); }));
}
CrustaceanFleet* crustacean_barracks_command(CrustaceanBarracks* barracks) {
	RestoreControllerInterface recruited;
	DUMPTOKEN(recruited.samples);
	barracks->controller = recruited;
	return new CrustaceanFleet(barracks->database, recruited, barracks->workers);
}
RestoreControllerInterface* crustacean_barracks_samples(const CrustaceanBarracks* barracks) {
	return new RestoreControllerInterface(barracks->controller.get());
}
CrustaceanOperation* crustacean_barracks_next(const CrustaceanBarracks* barracks) {
	return nextLetter<CrustaceanWorkerLetter>(
	    barracks->mine.heartbeat, barracks->mine.recruitRole, barracks->mine.terminateWorker);
}
CrustaceanWorkerTopic crustacean_worker_letter_topic(const CrustaceanWorkerLetter* letter) {
	return letter->topic;
}
CrustaceanReply crustacean_worker_letter_reply(const CrustaceanWorkerLetter* letter, const CrustaceanBarracks* barracks) {
	return toCommonReply(std::get<RestoreSimpleRequest>(letter->request).reply, barracks->mine.id());
}
CrustaceanOffer crustacean_worker_letter_offer(const CrustaceanWorkerLetter* letter) {
	return { toTitle(letter->invitation().role), letter->invitation().nodeIndex };
}
Standalone<StringRef>* crustacean_worker_letter_describe(const CrustaceanWorkerLetter* letter) {
	return new Standalone<StringRef>(StringRef(letter->invitation().toString()));
}
void crustacean_worker_letter_drop(CrustaceanWorkerLetter* letter) {
	delete letter;
}
CrustaceanLoaderPost* crustacean_barracks_hire_loader(CrustaceanBarracks* barracks,
                                                      const CrustaceanWorkerLetter* letter) {
	barracks->controller = letter->invitation().ci;
	barracks->loader = RestoreLoaderInterface();
	barracks->loader.get().initEndpoints();
	announceTokens(barracks->loader.get());
	return new CrustaceanLoaderPost{
		barracks->loader.get(), makeReference<CrustaceanLoaderPeers>(barracks->database, letter->invitation().ci)
	};
}
RestoreApplierInterface* crustacean_barracks_hire_applier(CrustaceanBarracks* barracks,
                                                          const CrustaceanWorkerLetter* letter) {
	barracks->controller = letter->invitation().ci;
	barracks->applier = RestoreApplierInterface();
	barracks->applier.get().initEndpoints();
	announceTokens(barracks->applier.get());
	return new RestoreApplierInterface(barracks->applier.get());
}
void crustacean_barracks_accept(const CrustaceanBarracks* barracks,
                                const CrustaceanWorkerLetter* letter,
                                int32_t repeated) {
	const ReplyPromise<RestoreRecruitRoleReply>& reply = letter->invitation().reply;
	if (barracks->loader.present()) {
		const RestoreLoaderInterface& loader = barracks->loader.get();
		reply.send(RestoreRecruitRoleReply(
		    repeated ? barracks->mine.id() : loader.id(), RestoreRole::Loader, loader));
	} else {
		const RestoreApplierInterface& applier = barracks->applier.get();
		reply.send(RestoreRecruitRoleReply(
		    repeated ? barracks->mine.id() : applier.id(), RestoreRole::Applier, applier));
	}
}
CrustaceanBackupUid crustacean_loader_post_id(const CrustaceanLoaderPost* post) {
	return toCrustacean(post->loader.id());
}
CrustaceanBackupUid crustacean_applier_id(const RestoreApplierInterface* applier) {
	return toCrustacean(applier->id());
}
}
