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
enum class CrustaceanConsoleVersions : int32_t { Matching, Mixed };
enum class CrustaceanConsolePlace : int32_t { Cluster, Configuration, Tenant };

struct CrustaceanConsole;
struct CrustaceanConsoleFeed;
struct CrustaceanConsoleSettings;
struct CrustaceanConsoleOutfit;

struct CrustaceanConsoleRelease {
	CrustaceanKey package, version, source, build, clusterFile;
	uint64_t protocol;
};
struct CrustaceanConsoleLimits {
	uint64_t memory;
	int32_t apiVersion, timeout;
};
struct CrustaceanConsoleScan {
	int64_t ceiling, interval;
	int32_t enabled, restart;
};
struct CrustaceanConsoleHeat {
	CrustaceanKey listing, begin, end;
	int32_t measure, count;
};
struct CrustaceanConsoleAudit {
	CrustaceanKey begin, end;
	uint64_t cancelled[2];
	int32_t type, engine;
};
struct CrustaceanConsoleSetting {
	CrustaceanKey name, value;
	int32_t isSet;
};
struct CrustaceanConsoleTenancy {
	CrustaceanKey name, replacement;
	CrustaceanReignItems<CrustaceanConsoleSetting> settings;
	uint64_t lock[2];
	int64_t tenant;
	int32_t deed, detail;
};
struct CrustaceanConsoleListing {
	CrustaceanKey begin, end;
	CrustaceanReignItems<int32_t> stages;
	int32_t count, skipped;
};
struct CrustaceanConsoleCluster {
	CrustaceanKey name, connection;
	int64_t prefix;
	int32_t groups, hasGroups, hasConnection;
	int32_t deed, kind, isForced;
	int32_t followsManagement, isRehearsal, isJoining, isReusing;
};
struct CrustaceanConsoleTenant {
	CrustaceanKey name;
	int64_t id;
	int32_t cluster, isNamed;
};
struct CrustaceanConsoleBlobs {
	CrustaceanKey begin, end;
	const int64_t* version;
	int32_t deed;
};
struct CrustaceanConsoleHeld {
	CrustaceanKey listing, begin, end;
	int64_t version;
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
	CrustaceanOperation* (*status)(CrustaceanConsole*);
	CrustaceanConsoleVersions (*versions)();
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
	CrustaceanOutcome (*storeAddress)(CrustaceanKey listing);
	CrustaceanOutcome (*stableAddress)(CrustaceanKey listing);
	CrustaceanOperation* (*hotRanges)(CrustaceanConsole*, CrustaceanConsoleHeat);
	CrustaceanOperation* (*registration)(CrustaceanKey stored);
	CrustaceanOutcome (*checkConnection)(CrustaceanKey text);
	CrustaceanOperation* (*orderCluster)(CrustaceanConsole*, CrustaceanConsoleCluster);
	CrustaceanOperation* (*configureCluster)(CrustaceanBackupTransaction*, CrustaceanConsoleCluster);
	CrustaceanOperation* (*listClusters)(CrustaceanConsole*, CrustaceanConsoleListing);
	CrustaceanOperation* (*cluster)(CrustaceanConsole*, CrustaceanKey name);
	CrustaceanOperation* (*metaclusterCapacity)(CrustaceanBackupTransaction*);
	CrustaceanOperation* (*orderTenant)(CrustaceanConsole*, CrustaceanConsoleTenancy);
	CrustaceanOperation* (*listTenants)(CrustaceanConsole*, CrustaceanConsoleListing);
	CrustaceanOperation* (*tenant)(CrustaceanBackupTransaction*, CrustaceanConsoleTenant);
	CrustaceanOperation* (*lockTenant)(CrustaceanBackupTransaction*, CrustaceanConsoleTenancy);
	CrustaceanOperation* (*tenantGroups)(CrustaceanBackupTransaction*, int32_t cluster, CrustaceanConsoleListing);
	CrustaceanOperation* (*tenantGroup)(CrustaceanBackupTransaction*, int32_t cluster, CrustaceanKey name);
	CrustaceanOutcome (*tenantPrefix)(CrustaceanConsole*);
	CrustaceanOperation* (*newestVersion)(CrustaceanConsole*);
	CrustaceanOperation* (*orderBlobs)(CrustaceanConsole*, CrustaceanConsoleBlobs);
	CrustaceanOperation* (*purge)(CrustaceanConsole*, CrustaceanConsoleBlobs);
	CrustaceanOperation* (*purged)(CrustaceanConsole*, CrustaceanKey purge);
	CrustaceanOperation* (*verifyBlobs)(CrustaceanConsole*, CrustaceanConsoleBlobs);
	CrustaceanOperation* (*granules)(CrustaceanBackupTransaction*,
	                                 CrustaceanKey begin,
	                                 CrustaceanKey end,
	                                 int32_t count);
	CrustaceanOutcome (*granuleKey)(CrustaceanKey begin, CrustaceanKey end, int64_t version);
	CrustaceanOutcome (*granule)(CrustaceanKey key, CrustaceanKey value);
	CrustaceanOutcome (*feedRange)(CrustaceanKey stored);
	CrustaceanOperation* (*changeFeed)(CrustaceanConsole*,
	                                   CrustaceanKey id,
	                                   int32_t change,
	                                   CrustaceanKey begin,
	                                   CrustaceanKey end);
	CrustaceanOperation* (*popFeed)(CrustaceanConsole*, CrustaceanKey id, int64_t version);
	CrustaceanConsoleFeed* (*followFeed)(CrustaceanConsole*, CrustaceanKey id, int64_t begin, int64_t end);
	CrustaceanOperation* (*feedChanges)(CrustaceanConsoleFeed*);
	CrustaceanOperation* (*feedReaches)(CrustaceanConsoleFeed*, int64_t version);
	void (*leaveFeed)(CrustaceanConsoleFeed*);
	CrustaceanOutcome (*storeId)(CrustaceanKey listing);
	CrustaceanOperation* (*audit)(CrustaceanConsole*, CrustaceanConsoleAudit);
	CrustaceanOutcome (*auditRecord)(CrustaceanKey stored);
	CrustaceanOperation* (*shards)(CrustaceanConsole*, CrustaceanKey begin, CrustaceanKey end);
	CrustaceanOperation* (*holders)(CrustaceanConsole*, CrustaceanKey key, int64_t version);
	CrustaceanOperation* (*held)(CrustaceanConsoleHeld);
	CrustaceanOperation* (*heldRows)(CrustaceanConsoleHeld);
	CrustaceanOutcome (*scan)(CrustaceanKey stored, CrustaceanConsoleScan* scan);
	CrustaceanOutcome (*scanRecord)(CrustaceanKey stored, CrustaceanConsoleScan scan);
};

extern "C" {
CrustaceanConsoleSettings* crustacean_console_receive(CrustaceanReignItems<CrustaceanKey> words,
                                                      CrustaceanConsoleRelease,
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
void crustacean_console_complete(CrustaceanKey text, void* list, void (*add)(void* list, CrustaceanKey));
void crustacean_console_hint(CrustaceanKey text, void* hint, void (*show)(void* hint, CrustaceanKey));
}
