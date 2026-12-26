#include "CrustaceanAddress.h"
#include "CrustaceanFlow.h"
#include "CrustaceanWorkerText.h"
#include "fdbclient/versions.h"
#include "fdbserver/FDBExecHelper.actor.h"
#include "fdbserver/Knobs.h"
#include "flow/Platform.h"
#include <numeric>

struct CrustaceanSpawningTerms {
	CrustaceanKey version;
	double patience;
	size_t output;
};

Future<int> spawnSimulated(std::vector<std::string> const& paramList,
                           double const& maxWaitTime,
                           bool const& isSync,
                           double const& maxSimDelayTime,
                           IClosable* const& parent);

extern "C" {
CrustaceanSpawningTerms crustacean_spawning_terms() {
	return { toCrustacean(StringRef(reinterpret_cast<const uint8_t*>(FDB_VT_VERSION), strlen(FDB_VT_VERSION))),
		     SERVER_KNOBS->SNAP_CREATE_MAX_TIMEOUT,
		     size_t(SERVER_KNOBS->MAX_FORKED_PROCESS_OUTPUT) };
}
uint64_t crustacean_spawning_copy(CrustaceanKey payload,
                                  UID id,
                                  CrustaceanKey folder,
                                  CrustaceanKey role,
                                  CrustaceanCompletion);
uint64_t crustacean_spawning_run(CrustaceanKey path,
                                 CrustaceanItems<CrustaceanKey> words,
                                 double patience,
                                 const double* longestDelay,
                                 CrustaceanCompletion);
void crustacean_storage_versions_note_latest(CrustaceanAddress, UID server, int64_t version);
void crustacean_storage_versions_note_durable(CrustaceanAddress, UID server, int64_t version);
void crustacean_storage_versions_report(CrustaceanAddress);
}

namespace {

std::string toPayload(const ExecCmdValueString& command) {
	const VectorRef<StringRef> words = command.getBinaryArgs();
	return std::accumulate(words.begin(),
	                       words.end(),
	                       command.getBinaryPath().toString() + (words.empty() ? "" : " "),
	                       [](const std::string& line, const StringRef& word) { return line + word.toString() + " "; });
}

} // namespace

Future<int> spawnProcess(std::string const& binPath,
                         std::vector<std::string> const& paramList,
                         double const& maxWaitTime,
                         bool const& isSync,
                         double const& maxSimDelayTime,
                         IClosable* const& parent) {
	if (g_network->isSimulated() && getExecPath() == binPath) {
		return spawnSimulated(paramList, maxWaitTime, isSync, maxSimDelayTime, parent);
	}
	std::vector<CrustaceanKey> words;
	std::transform(paramList.begin(), paramList.end(), std::back_inserter(words), crustaceanWorkerKey);
	return CrustaceanActor<int>::run([&](CrustaceanCompletion completion) {
		return crustacean_spawning_run(crustaceanWorkerKey(binPath),
		                               { words.data(), words.size() },
		                               maxWaitTime,
		                               isSync ? nullptr : &maxSimDelayTime,
		                               completion);
	});
}

Future<int> execHelper(ExecCmdValueString* const& execArg,
                       UID const& snapUID,
                       std::string const& folder,
                       std::string const& role) {
	const std::string payload = toPayload(*execArg);
	return CrustaceanActor<int>::run([&](CrustaceanCompletion completion) {
		return crustacean_spawning_copy(crustaceanWorkerKey(payload),
		                                snapUID,
		                                crustaceanWorkerKey(folder),
		                                crustaceanWorkerKey(role),
		                                completion);
	});
}

void setDataVersion(UID uid, Version version) {
	crustacean_storage_versions_note_latest(toCrustacean(g_network->getLocalAddress()), uid, version);
}
void setDataDurableVersion(UID uid, Version version) {
	crustacean_storage_versions_note_durable(toCrustacean(g_network->getLocalAddress()), uid, version);
}
void printStorageVersionInfo() {
	crustacean_storage_versions_report(toCrustacean(g_network->getLocalAddress()));
}
