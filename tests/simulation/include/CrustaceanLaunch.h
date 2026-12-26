#pragma once
#include "CrustaceanAddress.h"
#include "CrustaceanItems.h"

enum class CrustaceanLaunchRole : int32_t {
	ChangeClusterKey,
	ConsistencyCheck,
	UrgentConsistencyCheck,
	CreateTemplateDatabase,
	FlowTest,
	Server,
	FlowProcess,
	GenerateChecksums,
	CheckIntegrity,
	DumpFile,
	MultipleTesters,
	NetworkTestClient,
	NetworkTestServer,
	Restore,
	SearchMutations,
	Simulation,
	SkipListTest,
	Test,
	VersionedMapTest,
	UnitTests,
};
enum class CrustaceanLaunchTopic : int32_t {
	Say,
	Complain,
	ClusterFile,
	FileSystem,
	DataFolder,
	LogFolder,
	LogGroup,
	Parent,
	Tracer,
	StoreFile,
	TestFile,
	Key,
	Machine,
	Datacenter,
	Class,
	Crash,
	Unbuffered,
	Buffered,
	TraceClock,
	Knob,
	DerivedKnob,
	TestParameter,
	Locality,
	TestServers,
	MetricsFile,
	MetricsPrefix,
	TraceFormat,
	AllowedPrograms,
	BlobCredentials,
	UntestedCredentials,
	ConfigurationFolder,
	Profiler,
	FlowProcessName,
	FlowProcessEndpoint,
	TrustedSubnet,
	NewClusterKey,
	PublicKeyFile,
	InsecureKms,
	FutureProtocol,
	TlsCertificates,
	TlsKey,
	TlsPeers,
	TlsPassword,
	TlsAuthorities,
	MalformedKnob,
	ProfilerReady,
};
enum class CrustaceanLaunchConfiguration : int32_t { Disabled, Simple, Paxos };
enum class CrustaceanLaunchConnection : int32_t { Unneeded, FromSeedFile, FromSeedString, Found };
enum class CrustaceanLaunchEnding : int32_t { Fine, Refused };

struct CrustaceanLaunch;
struct CrustaceanLaunchDesk;

struct CrustaceanLaunchRelease {
	CrustaceanKey package, version, source, build, clusterFile;
};
struct CrustaceanLaunchFigures {
	CrustaceanLaunchRole role;
	CrustaceanLaunchConfiguration configuration;
	int32_t buggify, faultInjection, restarting, threadPool, testOnServers, urgentCheck, ioWarnsOnly, printsTime;
	int32_t testers;
	uint32_t seed;
	uint64_t logSize, logTotal, memory, virtualMemory, storageMemory, profiledMemory;
	double ioSeconds;
};
struct CrustaceanLaunchEncryption {
	int32_t compresses, authenticates, algorithm, isConfigurable, encodesLocations;
};
struct CrustaceanLaunchPrepared {
	CrustaceanLaunchEncryption encryption;
	int32_t isRestoring;
};

extern "C" {
CrustaceanOutcome crustacean_launch_begin(CrustaceanLaunchDesk*,
                                          CrustaceanReignItems<CrustaceanKey> words,
                                          CrustaceanLaunchRelease,
                                          uint32_t seed);
CrustaceanLaunchFigures crustacean_launch_figures(const CrustaceanLaunch*);
CrustaceanOutcome crustacean_launch_doorways(const CrustaceanLaunch*,
                                             CrustaceanReignItems<CrustaceanAddress> coordinators,
                                             CrustaceanReignItems<CrustaceanKey> hostnames);
void crustacean_launch_check_memory(const CrustaceanLaunch*, int64_t cache);
CrustaceanOutcome crustacean_launch_prepare(const CrustaceanLaunch*,
                                            CrustaceanKey folder,
                                            CrustaceanKey keyFile,
                                            CrustaceanLaunchEncryption usual,
                                            CrustaceanLaunchPrepared*);
void crustacean_launch_drop(CrustaceanLaunch*);
}
