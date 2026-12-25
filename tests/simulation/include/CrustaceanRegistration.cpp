#include "CrustaceanRegistration.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "CrustaceanLabels.h"

namespace {

enum class Directory : int32_t { Unread, Unlisted, FromProcess, FromDatabase };

Directory directoryOf(const ClusterControllerData& cluster, const Optional<Key>& process) {
	const auto listed = cluster.id_class.find(process);
	return !cluster.gotProcessClasses           ? Directory::Unread
	       : listed == cluster.id_class.end() ? Directory::Unlisted
	       : listed->second.classSource() == ProcessClass::DBSource ? Directory::FromDatabase
	                                                                : Directory::FromProcess;
}

CrustaceanRecord recordOf(UID id, Generation generation) {
	return { { id.first(), id.second() }, generation };
}

} // namespace

ProcessClass crustaceanClass(const ClusterControllerData& cluster, const RegisterWorkerRequest& request) {
	const auto process = request.wi.locality.processId();
	const auto known = cluster.id_worker.find(process);
	const bool acquainted = known != cluster.id_worker.end();
	const auto choice = crustacean_class_choice(
	    { recordOf(request.wi.id(), request.generation),
	      acquainted ? recordOf(known->second.details.interf.id(), known->second.gen) : CrustaceanRecord{},
	      acquainted,
	      int32_t(directoryOf(cluster, process)),
	      int32_t(request.initialClass.classType()) });
	return choice == CrustaceanClassChoice::Listed    ? cluster.id_class.at(process)
	       : choice == CrustaceanClassChoice::Initial ? request.initialClass
	                                                  : request.processClass;
}

Optional<uint8_t> crustaceanProximity(const ClusterControllerData& cluster, const RegisterWorkerRequest& request) {
	const auto proposed = cluster.changingDcIds.get();
	const auto adopted = cluster.changedDcIds.get();
	const auto proposedLabels = toLabels(proposed.second);
	const auto adoptedLabels = toLabels(adopted.second);
	const auto dataCenter = request.wi.locality.dcId();
	const int32_t proximity =
	    crustacean_proximity(request.wi.address() == g_network->getLocalAddress(),
	                         toLabel(dataCenter),
	                         { proposed.first, { proposed.second.present(), proposedLabels } },
	                         { adopted.first, { adopted.second.present(), adoptedLabels } });
	return proximity < 0 ? Optional<uint8_t>() : Optional<uint8_t>(uint8_t(proximity));
}

CrustaceanReception crustaceanReception(const ClusterControllerData& cluster,
                                        const LocalityData& host,
                                        UID newcomer,
                                        const Optional<UID>& recruit,
                                        const Optional<UID>& incumbent) {
	const UID recruited = recruit.present() ? recruit.get() : UID();
	const UID seated = incumbent.present() ? incumbent.get() : UID();
	return crustacean_reception({ { newcomer.first(), newcomer.second() },
	                              { recruited.first(), recruited.second() },
	                              { seated.first(), seated.second() },
	                              cluster.clusterControllerDcId != host.dcId(),
	                              recruit.present(),
	                              incumbent.present() });
}
