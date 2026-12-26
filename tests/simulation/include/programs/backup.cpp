#include "desk.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BuildFlags.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbclient/versions.h"
#include "flow/Platform.h"
#include "flow/SystemMonitor.h"
#include "flow/genericactors.actor.h"
#include <boost/system/system_error.hpp>
#include "flow/actorcompiler.h"

extern const char* getSourceVersion();

static CrustaceanToolErrand* receive(int argc, char* argv[], int32_t* status) {
	const std::vector<CrustaceanKey> words = toWords(argc, argv);
	const std::string build = jsonBuildInformation();
	const std::string clusterFile = platform::getDefaultClusterFilePath();
	const std::string timeFormat = BackupAgentBase::timeFormat();
	const std::vector<std::string> forms = IBackupContainer::getURLFormats();
	std::vector<CrustaceanKey> urlForms;
	for (const std::string& form : forms) {
		urlForms.push_back(toCrustacean(StringRef(form)));
	}
	const std::string source = getSourceVersion(), package = FDB_VT_PACKAGE_NAME, version = FDB_VT_VERSION;
	return crustacean_tool_receive(words,
	                               { toCrustacean(StringRef(package)),
	                                 toCrustacean(StringRef(version)),
	                                 toCrustacean(StringRef(source)),
	                                 toCrustacean(StringRef(build)),
	                                 toCrustacean(StringRef(clusterFile)),
	                                 toCrustacean(StringRef(timeFormat)),
	                                 urlForms,
	                                 currentProtocolVersion().version(),
	                                 CLIENT_KNOBS->BACKUP_DEFAULT_SNAPSHOT_INTERVAL_SEC,
	                                 int64_t(CLIENT_KNOBS->CORE_VERSIONSPERSECOND) },
	                               status);
}

static void chooseTraces(const CrustaceanToolDesk& desk) {
	if (desk.traces) {
		if (!desk.traceGroup.empty()) {
			setNetworkOption(FDBNetworkOptions::TRACE_LOG_GROUP, StringRef(desk.traceGroup));
		}
		if (desk.traceDirectory.empty()) {
			setNetworkOption(FDBNetworkOptions::TRACE_ENABLE);
		} else {
			setNetworkOption(FDBNetworkOptions::TRACE_ENABLE, StringRef(desk.traceDirectory));
		}
		if (!desk.traceFormat.empty()) {
			setNetworkOption(FDBNetworkOptions::TRACE_FORMAT, StringRef(desk.traceFormat));
		}
		setNetworkOption(FDBNetworkOptions::ENABLE_SLOW_TASK_PROFILING);
	}
	setNetworkOption(FDBNetworkOptions::DISABLE_CLIENT_STATISTICS_LOGGING);
}

static int run(int argc, char* argv[], const std::string& commandLine) {
	int32_t status = FDB_EXIT_SUCCESS;
	CrustaceanToolErrand* errand = receive(argc, argv, &status);
	if (!errand) {
		return status;
	}
	CrustaceanToolDesk desk;
	crustacean_tool_equip(errand, &desk, equip);
	chooseTraces(desk);

	BackupTLSConfig tls = toSecurity(desk);
	if (!tls.setupTLS()) {
		return FDB_EXIT_ERROR;
	}

	Error::init();
	std::set_new_handler(&platform::outOfMemory);
	setMemoryQuota(desk.virtualMemory);
	try {
		setupNetwork(0, UseMetrics::True);
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s\n", error.what());
		return FDB_EXIT_ERROR;
	}
	Future<Void> memoryUsageMonitor = startMemoryUsageMonitor(desk.memory);

	IKnobCollection::setupKnobs(desk.knobs);
	IKnobCollection::getMutableGlobalKnobCollection().initialize(Randomize::False, IsSimulated::False);

	TraceEvent("ProgramStart")
	    .setMaxEventLength(12000)
	    .detail("SourceVersion", getSourceVersion())
	    .detail("Version", FDB_VT_VERSION)
	    .detail("PackageName", FDB_VT_PACKAGE_NAME)
	    .detailf("ActualTime", "%lld", DEBUG_DETERMINISM ? 0 : time(NULL))
	    .setMaxFieldLength(10000)
	    .detail("CommandLine", commandLine)
	    .setMaxFieldLength(0)
	    .detail("MemoryLimit", desk.memory)
	    .detail("Proxy", desk.proxy)
	    .trackLatest("ProgramStart");
	TraceEvent::setNetworkThread();
	tls.setupBlobCredentials();

	const CrustaceanOutcome prepared = crustacean_tool_prepare(errand, &desk);
	if (prepared.state == CrustaceanState::Failed) {
		throw toError(prepared);
	}
	auto assignment = reinterpret_cast<CrustaceanToolAssignment*>(prepared.value);
	if (!assignment) {
		return FDB_EXIT_ERROR;
	}
	Future<Optional<Void>> performed = stopAfter(CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_tool_perform(assignment, completion); }));
	runNetwork();
	const bool failed = performed.isReady() && !performed.isError() && !performed.get().present();
	flushAndExit(failed ? FDB_EXIT_ERROR : FDB_EXIT_SUCCESS);
	return FDB_EXIT_SUCCESS;
}

int main(int argc, char* argv[]) {
	platformInit();
	int status = FDB_EXIT_SUCCESS;
	const std::string commandLine = toLine(argc, argv);
	try {
		registerCrashHandler();
		setvbuf(stdout, NULL, _IONBF, 0);
		setvbuf(stderr, NULL, _IONBF, 0);
		return run(argc, argv, commandLine);
	} catch (Error& error) {
		TraceEvent(SevError, "MainError").error(error);
		status = FDB_EXIT_MAIN_ERROR;
	} catch (boost::system::system_error& error) {
		if (g_network) {
			TraceEvent(SevError, "MainError").error(unknown_error()).detail("RootException", error.what());
		} else {
			fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code().value());
		}
		status = FDB_EXIT_MAIN_EXCEPTION;
	} catch (std::exception& error) {
		TraceEvent(SevError, "MainError").error(unknown_error()).detail("RootException", error.what());
		status = FDB_EXIT_MAIN_EXCEPTION;
	}
	flushAndExit(status);
}
