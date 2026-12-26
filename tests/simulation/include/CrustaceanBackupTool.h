#pragma once
#include "CrustaceanFileBackup.h"
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbrpc/Locality.h"
#include "flow/Trace.h"

enum class CrustaceanGear : int32_t {
	Crash,
	Trace,
	TraceDirectory,
	TraceFormat,
	TraceGroup,
	Memory,
	VirtualMemory,
	Knob,
	Locality,
	Credentials,
	AgentProxy,
	Proxy,
};
struct CrustaceanToolGear {
	CrustaceanGear gear;
	CrustaceanKey name, text;
	int64_t number;
};
struct CrustaceanToolDesk {
	bool traces = false;
	std::string traceDirectory, traceFormat, traceGroup;
	LocalityData localities;
	int64_t memory = 8LL << 30, virtualMemory = 0;
	std::vector<std::pair<std::string, std::string>> knobs;
	std::vector<std::string> credentials;
	std::string proxy;
};
struct CrustaceanToolRelease {
	CrustaceanKey package, version, source, build, clusterFile, timeFormat;
	CrustaceanReignItems<CrustaceanKey> urlForms;
	uint64_t protocol;
	int64_t intervalSeconds, versionsPerSecond;
};
struct CrustaceanToolKnobs {
	int64_t intervalSeconds, versionsPerSecond, tasks;
	double spinSeconds;
	double statusSeconds, statusJitter, pollsPerSecond, reviewSeconds;
	double leastCleanupSeconds;
	int64_t cleanupVersionsPerSecond, versionsPerHash, rows;
};
struct CrustaceanToolVitals {
	double mainThreadSeconds, processSeconds;
	int64_t memory, resident, tasks, process;
};
struct CrustaceanToolRequests {
	int64_t failed, successful, bytesSent;
};
struct CrustaceanConvertKnobs {
	uint64_t protocol;
	int64_t chunkBytes, versionsPerHash;
	int32_t blockBytes;
};
struct CrustaceanFileErrand;
struct CrustaceanFileAssignment;
struct CrustaceanToolErrand;
struct CrustaceanToolAssignment;

extern "C" {
CrustaceanToolErrand* crustacean_tool_receive(CrustaceanReignItems<CrustaceanKey> words,
                                              CrustaceanToolRelease,
                                              int32_t* status);
void crustacean_tool_equip(const CrustaceanToolErrand*,
                           CrustaceanToolDesk*,
                           void (*equip)(CrustaceanToolDesk*, CrustaceanToolGear));
int32_t crustacean_tool_secure(const CrustaceanToolErrand*);
CrustaceanOutcome crustacean_tool_prepare(CrustaceanToolErrand*, CrustaceanToolDesk*);
uint64_t crustacean_tool_perform(CrustaceanToolAssignment*, CrustaceanCompletion);
CrustaceanFileErrand* crustacean_converter_receive(CrustaceanReignItems<CrustaceanKey> words,
                                                   CrustaceanKey build,
                                                   int32_t* status);
CrustaceanFileErrand* crustacean_decoder_receive(CrustaceanReignItems<CrustaceanKey> words,
                                                 CrustaceanKey build,
                                                 int32_t* status);
void crustacean_files_equip(const CrustaceanFileErrand*,
                            CrustaceanToolDesk*,
                            void (*equip)(CrustaceanToolDesk*, CrustaceanToolGear));
int32_t crustacean_files_secure(const CrustaceanFileErrand*);
CrustaceanOutcome crustacean_files_prepare(CrustaceanFileErrand*, CrustaceanToolDesk*);
uint64_t crustacean_files_perform(CrustaceanFileAssignment*, CrustaceanConvertKnobs, CrustaceanCompletion);
}
