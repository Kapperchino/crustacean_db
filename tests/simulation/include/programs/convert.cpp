#include "files.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

static int run(int argc, char* argv[]) {
	int32_t status = FDB_EXIT_SUCCESS;
	const std::string build = jsonBuildInformation();
	const std::vector<CrustaceanKey> words = toWords(argc, argv);
	CrustaceanFileErrand* errand = crustacean_converter_receive(words, toCrustacean(StringRef(build)), &status);
	if (!errand) {
		return status;
	}
	CrustaceanToolDesk desk;
	crustacean_files_equip(errand, &desk, equip);
	chooseTraces(desk, "");
	platformInit();
	Error::init();
	setupNetwork(0, UseMetrics::True);
	TraceEvent::setNetworkThread();
	openTraceFile({}, 10 << 20, 10 << 20, desk.traceDirectory, "convert", desk.traceGroup);
	Future<Optional<Void>> performed = stopAfter(perform(errand, &desk));
	runNetwork();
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
