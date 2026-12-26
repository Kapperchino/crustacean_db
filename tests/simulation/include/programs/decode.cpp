#include "files.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbclient/versions.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

extern const char* getSourceVersion();

static int run(int argc, char* argv[]) {
	int32_t status = FDB_EXIT_SUCCESS;
	const std::string build = jsonBuildInformation();
	const std::vector<CrustaceanKey> words = toWords(argc, argv);
	CrustaceanFileErrand* errand = crustacean_decoder_receive(words, toCrustacean(StringRef(build)), &status);
	if (!errand) {
		return status;
	}
	CrustaceanToolDesk desk;
	crustacean_files_equip(errand, &desk, equip);
	chooseTraces(desk, "json");
	BackupTLSConfig security = toSecurity(desk);
	if (!security.setupTLS()) {
		TraceEvent(SevError, "TLSError").log();
		throw tls_error();
	}
	platformInit();
	Error::init();
	setupNetwork(0, UseMetrics::True);
	IKnobCollection::setupKnobs(desk.knobs);
	IKnobCollection::getMutableGlobalKnobCollection().initialize(Randomize::False, IsSimulated::False);
	TraceEvent("ProgramStart")
	    .setMaxEventLength(12000)
	    .detail("SourceVersion", getSourceVersion())
	    .detail("Version", FDB_VT_VERSION)
	    .detail("PackageName", FDB_VT_PACKAGE_NAME)
	    .detailf("ActualTime", "%lld", DEBUG_DETERMINISM ? 0 : time(NULL))
	    .setMaxFieldLength(10000)
	    .detail("CommandLine", toLine(argc, argv))
	    .setMaxFieldLength(0)
	    .trackLatest("ProgramStart");
	TraceEvent::setNetworkThread();
	openTraceFile({}, 10 << 20, 500 << 20, desk.traceDirectory, "decode", desk.traceGroup);
	security.setupBlobCredentials();
	Future<Optional<Void>> performed = stopAfter(perform(errand, &desk));
	runNetwork();
	flushTraceFileVoid();
	fflush(stdout);
	closeTraceFile();
	return FDB_EXIT_SUCCESS;
}

int main(int argc, char* argv[]) {
	try {
		return run(argc, argv);
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s\n", error.what());
		return FDB_EXIT_ERROR;
	} catch (std::exception& error) {
		TraceEvent(SevError, "MainError").error(unknown_error()).detail("RootException", error.what());
		return FDB_EXIT_MAIN_EXCEPTION;
	}
}
