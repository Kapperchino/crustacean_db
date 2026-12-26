#pragma once
#include "desk.h"
#include "fdbclient/BuildFlags.h"
#include "fdbclient/NativeAPI.actor.h"
#include "flow/Platform.h"

inline void chooseTraces(const CrustaceanToolDesk& desk, const std::string& usualFormat) {
	if (!desk.traces) {
		return;
	}
	if (desk.traceDirectory.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_ENABLE);
	} else {
		setNetworkOption(FDBNetworkOptions::TRACE_ENABLE, StringRef(desk.traceDirectory));
	}
	const std::string& format = desk.traceFormat.empty() ? usualFormat : desk.traceFormat;
	if (!format.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_FORMAT, StringRef(format));
	}
	if (!desk.traceGroup.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_LOG_GROUP, StringRef(desk.traceGroup));
	}
}

inline Future<Void> perform(CrustaceanFileErrand* errand, CrustaceanToolDesk* desk) {
	const CrustaceanConvertKnobs knobs = { currentProtocolVersion().versionWithFlags(),
		                                CLIENT_KNOBS->MUTATION_BLOCK_SIZE,
		                                CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE,
		                                CLIENT_KNOBS->BACKUP_LOGFILE_BLOCK_SIZE };
	const CrustaceanOutcome prepared = crustacean_files_prepare(errand, desk);
	demand(prepared);
	auto assignment = reinterpret_cast<CrustaceanFileAssignment*>(prepared.value);
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_files_perform(assignment, knobs, completion); });
}
