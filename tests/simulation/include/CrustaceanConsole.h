#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanItems.h"

enum class CrustaceanConsoleChoice : int32_t {
	ClusterFile,
	Database,
	Help,
	Trace,
	TraceDirectory,
	TraceGroup,
	Timeout,
	Commands,
	WithoutStatus,
	WithoutHints,
	StatusFile,
	Version,
	BuildFlags,
	TraceFormat,
	Knob,
	DescribeSecurity,
	ApiVersion,
	Memory,
	FutureProtocol,
	TlsPlugin,
	TlsCertificates,
	TlsKey,
	TlsPeers,
	TlsPassword,
	TlsAuthorities,
};
enum class CrustaceanConsoleExamination : int32_t { Skipped, Thorough };
enum class CrustaceanConsolePlace : int32_t { Cluster, Configuration, Tenant };

struct CrustaceanConsole;
struct CrustaceanConsoleSettings;
struct CrustaceanConsoleAlarm;
struct CrustaceanConsoleOutfit;

struct CrustaceanConsoleRelease {
	CrustaceanKey package, version, source, build, clusterFile;
	uint64_t protocol;
};
struct CrustaceanConsoleLimits {
	uint64_t memory;
	int32_t apiVersion, timeout;
};
struct CrustaceanConsoleErrand {
	CrustaceanReignItems<CrustaceanKey> words;
	CrustaceanBackupTransaction* transaction;
	CrustaceanConsoleAlarm* alarm;
	int64_t version;
	int32_t isOpen;
};
struct CrustaceanConsoleScan {
	int64_t ceiling, interval;
	int32_t enabled, restart;
};
struct CrustaceanConsoleDesk {
	CrustaceanConsole* console;
	void (*say)(CrustaceanKey);
	void (*complain)(CrustaceanKey);
	void (*flush)();
	CrustaceanBackupTransaction* (*begin)(CrustaceanConsole*, CrustaceanConsolePlace);
	CrustaceanOperation* (*enterTenant)(CrustaceanConsole*, CrustaceanKey name);
	void (*leaveTenant)(CrustaceanConsole*);
	CrustaceanOperation* (*readLine)(CrustaceanConsole*, CrustaceanKey prompt);
	void (*remember)(CrustaceanConsole*, CrustaceanKey line);
	CrustaceanOperation* (*interrupted)();
	CrustaceanOperation* (*connected)(CrustaceanConsole*);
	CrustaceanOperation* (*showStatus)(CrustaceanConsole*);
	Standalone<StringRef>* (*letters)(int32_t count);
	CrustaceanOperation* (*reboot)(CrustaceanConsole*,
	                               CrustaceanKey addresses,
	                               CrustaceanConsoleExamination,
	                               int32_t seconds);
	CrustaceanOperation* (*snapshot)(CrustaceanConsole*, CrustaceanKey id, CrustaceanKey command);
	CrustaceanOperation* (*recoverInto)(CrustaceanConsole*, CrustaceanKey datacenter);
	CrustaceanOperation* (*advance)(CrustaceanConsole*, int64_t version);
	CrustaceanOperation* (*sampling)(CrustaceanConsole*);
	CrustaceanOutcome (*secondAddress)(CrustaceanKey worker);
	CrustaceanOutcome (*partner)(CrustaceanKey listing);
	CrustaceanOutcome (*canonical)(CrustaceanKey place);
	CrustaceanOutcome (*schema)();
	CrustaceanOutcome (*scan)(CrustaceanKey stored, CrustaceanConsoleScan* scan);
	CrustaceanOutcome (*scanRecord)(CrustaceanKey stored, CrustaceanConsoleScan scan);
	CrustaceanOperation* (*perform)(CrustaceanConsole*, CrustaceanConsoleErrand);
};

extern "C" {
CrustaceanConsoleSettings* crustacean_console_receive(CrustaceanReignItems<CrustaceanKey> words,
                                                      CrustaceanConsoleRelease,
                                                      int32_t (*showStatus)(CrustaceanKey path),
                                                      void (*say)(CrustaceanKey),
                                                      void (*complain)(CrustaceanKey),
                                                      int32_t* status);
CrustaceanConsoleLimits crustacean_console_limits(const CrustaceanConsoleSettings*);
void crustacean_console_equip(const CrustaceanConsoleSettings*,
                              CrustaceanConsoleOutfit*,
                              void (*equip)(CrustaceanConsoleOutfit*,
                                            CrustaceanConsoleChoice,
                                            CrustaceanKey name,
                                            CrustaceanKey text));
uint64_t crustacean_console_run(CrustaceanConsoleSettings*, CrustaceanConsoleDesk, CrustaceanCompletion);
void crustacean_console_silence(CrustaceanConsoleAlarm*);
void crustacean_console_forget(CrustaceanConsoleAlarm*);
void crustacean_console_complete(CrustaceanKey text, void* list, void (*add)(void* list, CrustaceanKey));
void crustacean_console_hint(CrustaceanKey text, void* hint, void (*show)(void* hint, CrustaceanKey));
}
