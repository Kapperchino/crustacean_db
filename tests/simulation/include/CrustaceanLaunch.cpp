#define BOOST_DATE_TIME_NO_LIB
#include <boost/interprocess/managed_shared_memory.hpp>
#include <unistd.h>
#ifdef __linux__
#include <csignal>
#include <sys/prctl.h>
#endif

#include "CrustaceanLaunch.h"
#include "CrustaceanManagement.h"
#include "fdbclient/ActorLineageProfiler.h"
#include "fdbclient/ClusterConnectionFile.h"
#include "fdbclient/IKeyValueStore.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbclient/Tracing.h"
#include "fdbclient/versions.h"
#include "fdbrpc/AsyncFileCached.actor.h"
#include "fdbrpc/FlowProcess.actor.h"
#include "fdbrpc/IPAllowList.h"
#include "fdbrpc/Net2FileSystem.h"
#include "fdbrpc/WellKnownEndpoints.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/CoroFlow.h"
#include "fdbserver/NetworkTest.h"
#include "fdbserver/RemoteIKeyValueStore.actor.h"
#include "fdbserver/RestoreWorkerInterface.actor.h"
#include "fdbserver/SimulatedCluster.h"
#include "fdbserver/TesterInterface.actor.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "fdbserver/workloads/workloads.actor.h"
#include "flow/CodeProbe.h"
#include "flow/FaultInjection.h"
#include "flow/Histogram.h"
#include "flow/Platform.h"
#include "flow/SystemMonitor.h"
#include "flow/TLSConfig.actor.h"
#include "flow/UnitTest.h"
#include "flow/genericactors.actor.h"

extern std::string jsonBuildInformation();
extern void skipListTest();
extern void dsltest();
extern void versionedMapTest();
extern void createTemplateDatabase();
extern const char* getSourceVersion();
extern const int MAX_CLUSTER_FILE_BYTES;
extern bool g_crashOnError;
extern Future<Void> startSystemMonitor(std::string dataFolder,
                                       Optional<Standalone<StringRef>> dcId,
                                       Optional<Standalone<StringRef>> zoneId,
                                       Optional<Standalone<StringRef>> machineId,
                                       Optional<Standalone<StringRef>> datahallId);

struct CrustaceanLaunchDesk {
	std::string clusterFile, fileSystem, dataFolder, logFolder = ".", logGroup = "default", storeFile;
	std::string testFile = "tests/default.txt", testServers, metricsFile, metricsPrefix, allowedPrograms;
	std::string configurationFolder, processName, newClusterKey, publicKeyFile;
	Optional<Standalone<StringRef>> machine, datacenter;
	ProcessClass processClass = ProcessClass(ProcessClass::UnsetClass, ProcessClass::CommandLineSource);
	std::vector<std::pair<std::string, std::string>> knobs;
	std::map<std::string, std::string> manualKnobs, profiler;
	std::vector<std::string> blobCredentials;
	UnitTestParameters testParameters;
	LocalityData localities;
	IPAllowList allowed;
	TLSConfig security = TLSConfig(TLSEndpointType::SERVER);
	Endpoint processEndpoint;
	Reference<IClusterConnectionRecord> connection;
	NetworkAddressList publicAddresses, listenAddresses;
	int doorways = 0;
};

namespace {

using Desk = CrustaceanLaunchDesk;
using Part = CrustaceanLaunchRole;
using Topic = CrustaceanLaunchTopic;

std::string textOf(CrustaceanKey text) {
	return toRef(text).toString();
}
CrustaceanKey keyOf(const std::string& text) {
	return toCrustacean(StringRef(text));
}

CrustaceanKey viewed(const char* text) {
	return { reinterpret_cast<const uint8_t*>(text), strlen(text) };
}

void* watchParent(void* parent) {
	const std::unique_ptr<int> expected(static_cast<int*>(parent));
	do {
		sleep(1);
	} while (getppid() == *expected);
	criticalError(FDB_EXIT_SUCCESS, "ParentProcessExited", "Parent process exited");
	return nullptr;
}

void buffer(int mode, size_t size) {
	setvbuf(stdout, nullptr, mode, size);
	setvbuf(stderr, nullptr, mode, size);
}

TracerType tracerNamed(const std::string& name) {
	if (name == "log_file") {
		return TracerType::LOG_FILE;
	}
	return name == "network_lossy" ? TracerType::NETWORK_LOSSY : TracerType::DISABLED;
}

Endpoint endpointAt(const std::string& address, const std::string& token) {
	NetworkAddressList addresses;
	addresses.address = NetworkAddress::parse(address);
	return Endpoint(addresses, UID::fromString(token));
}

void startProfiler(const std::map<std::string, std::string>& settings) {
	try {
		ProfilerConfig::instance().reset(settings);
	} catch (ConfigError& error) {
		printf("Error seting up profiler: %s", error.description.c_str());
		flushAndExit(FDB_EXIT_ERROR);
	}
}

void take(Desk& desk, Topic topic, const std::string& name, const std::string& value) {
	switch (topic) {
	case Topic::Say:
	case Topic::Complain:
		return;
	case Topic::ClusterFile:
		desk.clusterFile = value;
		return;
	case Topic::FileSystem:
		desk.fileSystem = value;
		return;
	case Topic::DataFolder:
		desk.dataFolder = value;
		return;
	case Topic::LogFolder:
		desk.logFolder = value;
		return;
	case Topic::LogGroup:
		desk.logGroup = value;
		return;
	case Topic::Parent:
		startThread(&watchParent, new int(atoi(value.c_str())), 0, "fdb-parentwatch");
		return;
	case Topic::Tracer:
		openTracer(tracerNamed(value));
		return;
	case Topic::StoreFile:
		desk.storeFile = value;
		return;
	case Topic::TestFile:
		desk.testFile = value;
		return;
	case Topic::Key:
		return;
	case Topic::Machine:
		desk.machine = value;
		return;
	case Topic::Datacenter:
		desk.datacenter = value;
		return;
	case Topic::Class:
		desk.processClass = ProcessClass(value, ProcessClass::CommandLineSource);
		return;
	case Topic::Crash:
		g_crashOnError = true;
		return;
	case Topic::Unbuffered:
		buffer(_IONBF, 0);
		return;
	case Topic::Buffered:
		buffer(_IOFBF, BUFSIZ);
		return;
	case Topic::TraceClock:
		g_trace_clock.store(value == "realtime" ? TRACE_CLOCK_REALTIME : TRACE_CLOCK_NOW);
		return;
	case Topic::Knob:
		desk.manualKnobs[name] = value;
		desk.knobs.emplace_back(name, value);
		return;
	case Topic::DerivedKnob:
		desk.knobs.emplace_back(name, value);
		return;
	case Topic::TestParameter:
		desk.testParameters.set(name, value);
		return;
	case Topic::Locality:
		desk.localities.set(Standalone<StringRef>(name), Standalone<StringRef>(value));
		return;
	case Topic::TestServers:
		desk.testServers = value;
		return;
	case Topic::MetricsFile:
		desk.metricsFile = value;
		return;
	case Topic::MetricsPrefix:
		desk.metricsPrefix = value;
		return;
	case Topic::TraceFormat:
		selectTraceFormatter(value);
		return;
	case Topic::AllowedPrograms:
		desk.allowedPrograms = value;
		return;
	case Topic::BlobCredentials:
		desk.blobCredentials.push_back(value);
		return;
	case Topic::UntestedCredentials:
		TraceEvent(SevError, "FastRestoreGetBlobCredentialFile")
		    .detail("Reason", "Set blob credetial via env variable is not tested yet");
		return;
	case Topic::ConfigurationFolder:
		desk.configurationFolder = value;
		return;
	case Topic::Profiler:
		desk.profiler.emplace(name, value);
		return;
	case Topic::ProfilerReady:
		startProfiler(desk.profiler);
		return;
	case Topic::FlowProcessName:
		desk.processName = value;
		return;
	case Topic::FlowProcessEndpoint:
		desk.processEndpoint = endpointAt(name, value);
		return;
	case Topic::TrustedSubnet:
		desk.allowed.addTrustedSubnet(value);
		return;
	case Topic::NewClusterKey:
		desk.newClusterKey = value;
		return;
	case Topic::PublicKeyFile:
		desk.publicKeyFile = value;
		return;
	case Topic::InsecureKms:
		TraceEvent(SevWarnAlways, "RESTKmsConnAllowNotSecureConnection");
		return;
	case Topic::FutureProtocol:
		::useFutureProtocolVersion();
		return;
	case Topic::TlsCertificates:
		desk.security.setCertificatePath(value);
		return;
	case Topic::TlsKey:
		desk.security.setKeyPath(value);
		return;
	case Topic::TlsPeers:
		desk.security.addVerifyPeers(value);
		return;
	case Topic::TlsPassword:
		desk.security.setPassword(value);
		return;
	case Topic::TlsAuthorities:
		desk.security.setCAPath(value);
		return;
	case Topic::MalformedKnob:
		TraceEvent(SevWarnAlways, "MalformedEnvironmentVariableKnob").detail("Key", value);
		return;
	}
}

template <class Work, class Explain>
auto explaining(Work work, Explain explain) -> decltype(work()) {
	try {
		return work();
	} catch (Error& error) {
		fprintf(stderr, "%s\n", explain(error).c_str());
		throw;
	}
}

Reference<IClusterConnectionRecord> connectionFromSeed(const std::string& clusterFile, const std::string& seed) {
	const auto connection =
	    explaining([&] { return ClusterConnectionString(seed); },
	               [&](const Error& error) { return ClusterConnectionString::getErrorString(seed, error); });
	return makeReference<ClusterConnectionFile>(clusterFile, connection);
}

Reference<IClusterConnectionRecord> connectionFound(const std::string& clusterFile) {
	std::pair<std::string, bool> resolved;
	return explaining(
	    [&]() -> Reference<IClusterConnectionRecord> {
		    resolved = ClusterConnectionFile::lookupClusterFileName(clusterFile);
		    return makeReference<ClusterConnectionFile>(resolved.first);
	    },
	    [&](const Error& error) { return ClusterConnectionFile::getErrorString(resolved, error); });
}

std::string seedIn(const std::string& file) {
	return explaining([&] { return readFileBytes(file, MAX_CLUSTER_FILE_BYTES); },
	                  [&](const Error& error) {
		                  return ClusterConnectionFile::getErrorString(std::make_pair(file, false), error);
	                  });
}

Reference<IClusterConnectionRecord> connect(const std::string& clusterFile,
                                            CrustaceanLaunchConnection connection,
                                            const std::string& seed) {
	switch (connection) {
	case CrustaceanLaunchConnection::Unneeded:
		return Reference<IClusterConnectionRecord>();
	case CrustaceanLaunchConnection::FromSeedFile:
		return connectionFromSeed(clusterFile, seedIn(seed));
	case CrustaceanLaunchConnection::FromSeedString:
		return connectionFromSeed(clusterFile, seed);
	case CrustaceanLaunchConnection::Found:
		return connectionFound(clusterFile);
	}
	UNREACHABLE();
}

void list(const std::vector<std::string>& found, void* names, void (*add)(void*, CrustaceanKey)) {
	for (const auto& name : found) {
		add(names, keyOf(name));
	}
}

const char* const SHARED_MEMORY = "fdbserver_shared_memory_id";
const int MOST_TRIES = 10;

UID idShared(UID* id, const char* failure) {
	if (!id) {
		criticalError(FDB_EXIT_ERROR, "SharedMemoryError", failure);
	}
	return *id;
}

UID sharedMachineId() {
	namespace shared = boost::interprocess;
	const UID proposed = deterministicRandom()->randomUniqueID();
#if DEBUG_DETERMINISM
	return proposed;
#else
	for (int tries = 1;; ++tries) {
		try {
			shared::managed_shared_memory segment(shared::open_or_create, SHARED_MEMORY, 1000);
			return idShared(segment.find_or_construct<UID>("machineId")(proposed),
			                "Could not locate or create shared memory - 'machineId'");
		} catch (shared::interprocess_exception&) {
			try {
				shared::managed_shared_memory segment(shared::open_read_only, SHARED_MEMORY);
				return idShared(segment.find<UID>("machineId").first, "Could not locate shared memory - 'machineId'");
			} catch (shared::interprocess_exception& failure) {
				if (tries == MOST_TRIES) {
					criticalError(FDB_EXIT_ERROR,
					              "SharedMemoryError",
					              format("Could not open shared memory - %s", failure.what()).c_str());
				}
			}
		}
	}
#endif
}

void locate(Desk& desk) {
	LocalityData& localities = desk.localities;
	const bool hasZone = localities.isPresent(LocalityData::keyZoneId);
	const bool hasMachine = localities.isPresent(LocalityData::keyMachineId);
	const bool isPlaced = desk.machine.present() || (hasZone && hasMachine);
	const Optional<Standalone<StringRef>> machine =
	    isPlaced ? desk.machine : Optional<Standalone<StringRef>>(Standalone<StringRef>(sharedMachineId().toString()));
	if (!hasZone) {
		localities.set(LocalityData::keyZoneId, machine);
	}
	if (!hasMachine) {
		localities.set(LocalityData::keyMachineId, machine);
	}
	if (!localities.isPresent(LocalityData::keyDcId) && desk.datacenter.present()) {
		localities.set(LocalityData::keyDcId, desk.datacenter);
	}
}

CrustaceanLaunch* begin(Desk& desk, int argc, char** argv) {
	const std::string build = jsonBuildInformation();
	const std::string clusterFile = platform::getDefaultClusterFilePath();
	const CrustaceanLaunchRelease release = { viewed(FDB_VT_PACKAGE_NAME),
		                                      viewed(FDB_VT_VERSION),
		                                      viewed(getSourceVersion()),
		                                      keyOf(build),
		                                      keyOf(clusterFile) };
	std::vector<CrustaceanKey> words;
	for (int index = 0; index < argc; ++index) {
		words.push_back(viewed(argv[index]));
	}
	const CrustaceanOutcome begun = crustacean_launch_begin(&desk, words, release, platform::getRandomSeed());
	demand(begun);
	locate(desk);
	return reinterpret_cast<CrustaceanLaunch*>(begun.value);
}

void findAddresses(const CrustaceanLaunch* launch, const Desk& desk) {
	std::vector<CrustaceanAddress> coordinators;
	std::vector<std::string> hostnames;
	if (desk.connection) {
		const ClusterConnectionString& connection = desk.connection->getConnectionString();
		for (const auto& address : connection.coords) {
			coordinators.push_back(toCrustacean(address));
		}
		for (const auto& hostname : connection.hostnames) {
			hostnames.push_back(hostname.toString());
		}
	}
	std::vector<CrustaceanKey> names;
	for (const auto& hostname : hostnames) {
		names.push_back(keyOf(hostname));
	}
	demand(crustacean_launch_doorways(launch, coordinators, names));
}

void setKnobs(const Desk& desk, const CrustaceanLaunchFigures& figures) {
	const auto isSimulated = IsSimulated(figures.role == Part::Simulation);
	IKnobCollection::setGlobalKnobCollection(IKnobCollection::Type::SERVER, Randomize::True, isSimulated);
	auto& knobs = IKnobCollection::getMutableGlobalKnobCollection();
	const auto limit = KnobValue::create(int64_t(figures.memory));
	knobs.setKnob("log_directory", KnobValue::create(desk.logFolder));
	knobs.setKnob("conn_file", KnobValue::create(desk.clusterFile));
	if (!isSimulated && figures.memory > 0) {
		knobs.setKnob("commit_batches_mem_bytes_hard_limit", limit);
	}
	IKnobCollection::setupKnobs(desk.knobs);
	knobs.setKnob("server_mem_limit", limit);
	knobs.initialize(Randomize::True, isSimulated);
	if (!SERVER_KNOBS->ALLOW_DANGEROUS_KNOBS && SERVER_KNOBS->REMOTE_KV_STORE) {
		fprintf(stderr,
		        "ERROR : explicitly setting REMOTE_KV_STORE is dangerous! set ALLOW_DANGEROUS_KNOBS to proceed "
		        "anyways\n");
		flushAndExit(FDB_EXIT_ERROR);
	}
	EvictablePageCache::evictionPolicyStringToEnum(FLOW_KNOBS->CACHE_EVICTION_POLICY);
}

void teach(const char* program) {
	fprintf(stderr, "Try `%s --help' for more information.\n", program);
	flushAndExit(FDB_EXIT_ERROR);
}

bool isAddressed(Part role) {
	return role == Part::Server || role == Part::NetworkTestServer || role == Part::Restore ||
	       role == Part::FlowProcess;
}

Future<Void> bind(const char* program, const NetworkAddress& address, const NetworkAddress& listened) {
	try {
		const Future<Void> failure = FlowTransport::transport().bind(address, listened);
		if (failure.isReady()) {
			failure.get();
		}
		return failure;
	} catch (Error& error) {
		TraceEvent("BindError").error(error);
		fprintf(stderr,
		        "Error initializing networking with public address %s and listen address %s (%s)\n",
		        address.toString().c_str(),
		        listened.toString().c_str(),
		        error.what());
		teach(program);
		throw;
	}
}

void loadPublicKeys(const std::string& file) {
	if (file.empty()) {
		TraceEvent(SevInfo, "AuthzPublicKeyFileNotSet");
		return;
	}
	try {
		FlowTransport::transport().loadPublicKeyFile(file);
	} catch (Error& error) {
		TraceEvent("AuthzPublicKeySetLoadError").error(error);
	}
	FlowTransport::transport().watchPublicKeyFile(file);
}

void startSimulation(const CrustaceanLaunch* launch, const Desk& desk, const CrustaceanLaunchFigures& figures) {
	findAddresses(launch, desk);
	startNewSimulator(figures.printsTime);
	openTraceFile({}, figures.logSize, figures.logTotal, desk.logFolder, "trace", desk.logGroup);
	openTracer(
	    TracerType(deterministicRandom()->randomInt(int(TracerType::DISABLED), int(TracerType::SIM_END))));
}

std::vector<Future<Void>> startNetwork(const char* program,
                                       const CrustaceanLaunch* launch,
                                       Desk& desk,
                                       const CrustaceanLaunchFigures& figures) {
	g_network = newNet2(desk.security, figures.threadPool, true);
	g_network->addStopCallback(Net2FileSystem::stop);
	FlowTransport::createInstance(false, 1, WLTOKEN_RESERVED_COUNT, &desk.allowed);
	findAddresses(launch, desk);
	const bool isBound = isAddressed(figures.role);
	const NetworkAddressList &addresses = desk.publicAddresses, &listened = desk.listenAddresses;
	if (isBound && !desk.doorways) {
		fprintf(stderr, "ERROR: The -p or --public-address option is required\n");
		teach(program);
	}
	openTraceFile(addresses.address,
	              figures.logSize,
	              figures.logTotal,
	              desk.logFolder,
	              "trace",
	              desk.logGroup,
	              "",
	              "",
	              InitializeTraceMetrics::True);
	g_network->initTLS();
	loadPublicKeys(desk.publicKeyFile);
	if (FLOW_KNOBS->ALLOW_TOKENLESS_TENANT_ACCESS) {
		TraceEvent(SevWarnAlways, "AuthzTokenlessAccessEnabled");
	}
	std::vector<Future<Void>> failures;
	if (isBound) {
		failures.push_back(bind(program, addresses.address, listened.address));
	}
	if (isBound && addresses.secondaryAddress.present()) {
		failures.push_back(bind(program, addresses.secondaryAddress.get(), listened.secondaryAddress.get()));
	}
	Net2FileSystem::newFileSystem(figures.ioWarnsOnly ? -figures.ioSeconds : figures.ioSeconds, desk.fileSystem);
	g_network->initMetrics();
	FlowTransport::transport().initMetrics();
	return failures;
}

std::string workingDirectory() {
	try {
		return platform::getWorkingDirectory();
	} catch (Error& error) {
		if (error.code() != error_code_platform_error) {
			throw;
		}
		return "<unknown>";
	}
}

template <class Words>
std::string joined(const Words& words) {
	std::string line;
	for (const auto& word : words) {
		line += (line.empty() ? "" : " ") + std::string(word);
	}
	return line;
}

void announce(const Desk& desk, const CrustaceanLaunchFigures& figures, const std::string& commandLine) {
	const std::string environment = joined(getEnvironmentKnobOptions());
	TraceEvent("ProgramStart")
	    .setMaxEventLength(12000)
	    .detail("RandomSeed", figures.seed)
	    .detail("SourceVersion", getSourceVersion())
	    .detail("Version", FDB_VT_VERSION)
	    .detail("PackageName", FDB_VT_PACKAGE_NAME)
	    .detail("FileSystem", desk.fileSystem)
	    .detail("DataFolder", desk.dataFolder)
	    .detail("WorkingDirectory", workingDirectory())
	    .detail("ClusterFile", desk.connection ? desk.connection->toString() : "")
	    .detail("ConnectionString", desk.connection ? desk.connection->getConnectionString().toString() : "")
	    .detailf("ActualTime", "%lld", DEBUG_DETERMINISM ? 0 : time(nullptr))
	    .setMaxFieldLength(10000)
	    .detail("EnvironmentKnobOptions", environment.empty() ? "none" : environment)
	    .detail("CommandLine", commandLine)
	    .setMaxFieldLength(0)
	    .detail("BuggifyEnabled", bool(figures.buggify))
	    .detail("FaultInjectionEnabled", bool(figures.faultInjection))
	    .detail("MemoryLimit", figures.memory)
	    .detail("VirtualMemoryLimit", figures.virtualMemory)
	    .detail("ProtocolVersion", currentProtocolVersion())
	    .trackLatest("ProgramStart");
}

Future<Void> reportHistograms() {
	return recurring([] { GetHistogramRegistry().logReport(); }, SERVER_KNOBS->HISTOGRAM_REPORT_INTERVAL);
}

void simulate(const CrustaceanLaunch* launch, const Desk& desk, const CrustaceanLaunchFigures& figures) {
	TraceEvent("Simulation").detail("TestFile", desk.testFile);
	const Future<Void> histograms = reportHistograms();
	CLIENT_KNOBS->trace();
	FLOW_KNOBS->trace();
	SERVER_KNOBS->trace();

	const std::string folder = desk.dataFolder.empty() ? "simfdb" : desk.dataFolder;
	const std::string keyFile = getTestEncryptionFileName();
	const CrustaceanLaunchEncryption usual = {
		0, 0, FLOW_KNOBS->ENCRYPT_HEADER_AUTH_TOKEN_ALGO, CLIENT_KNOBS->ENABLE_CONFIGURABLE_ENCRYPTION, 0
	};
	CrustaceanLaunchPrepared prepared;
	demand(crustacean_launch_prepare(launch, keyOf(folder), keyOf(keyFile), usual, &prepared));
	if (figures.restarting) {
		const CrustaceanLaunchEncryption& encryption = prepared.encryption;
		auto& knobs = IKnobCollection::getMutableGlobalKnobCollection();
		knobs.setKnob("enable_blob_granule_compression", KnobValue::create(bool(encryption.compresses)));
		knobs.setKnob("encrypt_header_auth_token_enabled", KnobValue::create(bool(encryption.authenticates)));
		knobs.setKnob("encrypt_header_auth_token_algo", KnobValue::create(int(encryption.algorithm)));
		knobs.setKnob("enable_configurable_encryption", KnobValue::create(bool(encryption.isConfigurable)));
		knobs.setKnob("shard_encode_location_metadata", KnobValue::create(bool(encryption.encodesLocations)));
	}
	setupAndRun(folder, desk.testFile.c_str(), figures.restarting, prepared.isRestoring, desk.allowedPrograms);
	g_simulator->run();
}

Future<Optional<Void>> perform(Future<Void> work) {
	const Future<Optional<Void>> performed = stopAfter(work);
	g_network->run();
	return performed;
}

ConfigDBType storeOf(CrustaceanLaunchConfiguration configuration) {
	switch (configuration) {
	case CrustaceanLaunchConfiguration::Disabled:
		return ConfigDBType::DISABLED;
	case CrustaceanLaunchConfiguration::Simple:
		return ConfigDBType::SIMPLE;
	case CrustaceanLaunchConfiguration::Paxos:
		return ConfigDBType::PAXOS;
	}
	UNREACHABLE();
}

Future<Optional<Void>> serve(const Desk& desk,
                             const CrustaceanLaunchFigures& figures,
                             std::vector<Future<Void>> actors) {
	auto* credentials = static_cast<std::vector<std::string>*>(g_network->global(INetwork::enBlobCredentialFiles));
	if (credentials) {
		credentials->insert(credentials->end(), desk.blobCredentials.begin(), desk.blobCredentials.end());
	}
	const std::string folder =
	    desk.dataFolder.empty() ? format("fdb/%d/", desk.publicAddresses.address.port) : desk.dataFolder;
	ASSERT(desk.connection);
	if (desk.processClass == ProcessClass::FastRestoreClass) {
		printf("Run as fast restore worker\n");
		actors.push_back(restoreWorker(desk.connection, desk.localities, folder));
		const Future<Optional<Void>> restored = stopAfter(waitForAll(actors));
		printf("Fast restore worker started\n");
		g_network->run();
		printf("g_network->run() done\n");
		return restored;
	}
	setupRunLoopProfiler();
	actors.push_back(fdbd(desk.connection,
	                      desk.localities,
	                      desk.processClass,
	                      folder,
	                      folder,
	                      figures.storageMemory,
	                      desk.metricsFile,
	                      desk.metricsPrefix,
	                      figures.profiledMemory,
	                      desk.allowedPrograms,
	                      desk.configurationFolder,
	                      desk.manualKnobs,
	                      storeOf(figures.configuration),
	                      figures.urgentCheck));
	actors.push_back(reportHistograms());
	return perform(waitForAll(actors));
}

Future<Void> monitorSystem(const Desk& desk) {
	return startSystemMonitor(
	    desk.dataFolder, desk.datacenter, desk.machine, desk.machine, desk.localities.dataHallId());
}

Future<Optional<Void>> test(const Desk& desk, test_type_t type, test_location_t location, int testers) {
	return perform(
	    runTests(desk.connection, type, location, testers, desk.testFile, StringRef(), desk.localities));
}

Future<Optional<Void>> testWatched(const Desk& desk, test_type_t type, test_location_t location, int testers) {
	setupRunLoopProfiler();
	const Future<Void> monitor = monitorSystem(desk);
	return test(desk, type, location, testers);
}

Future<Optional<Void>> testUnits(const Desk& desk) {
	setupRunLoopProfiler();
	const Future<Void> monitor = monitorSystem(desk);
	return perform(runTests(desk.connection,
	                        TEST_TYPE_UNIT_TESTS,
	                        TEST_HERE,
	                        1,
	                        desk.testFile,
	                        StringRef(),
	                        desk.localities,
	                        desk.testParameters));
}

Future<Optional<Void>> generateChecksums(const std::string& file) {
	try {
		GenerateIOLogChecksumFile(file);
		return Optional<Void>(Void());
	} catch (Error& error) {
		fprintf(stderr, "Fatal Error: %s\n", error.what());
		return Optional<Void>();
	}
}

Future<Optional<Void>> runProcess(const Desk& desk, const CrustaceanLaunchFigures& figures) {
	const std::string traceFormat = getTraceFormatExtension();
	closeTraceFile();
	disposeTraceFileWriter();
	selectTraceFormatter(traceFormat);
	openTraceFile(
	    g_network->getLocalAddress(), figures.logSize, figures.logTotal, desk.logFolder, "trace", desk.logGroup);
	const Future<Void> monitor = monitorSystem(desk);
	TraceEvent(SevDebug, "StartingFlowProcess").detail("FlowProcessName", desk.processName);
#ifdef __linux__
	prctl(PR_SET_PDEATHSIG, SIGTERM);
	if (getppid() == 1) {
		flushAndExit(FDB_EXIT_SUCCESS);
	}
#endif
	if (desk.processName == "KeyValueStoreProcess") {
		ProcessFactory<KeyValueStoreProcess>(desk.processName.c_str());
	}
	return perform(runFlowProcess(desk.processName, desk.processEndpoint));
}

Future<Optional<Void>> play(const CrustaceanLaunch* launch,
                            const Desk& desk,
                            const CrustaceanLaunchFigures& figures,
                            const std::vector<Future<Void>>& failures) {
	switch (figures.role) {
	case Part::Simulation:
		simulate(launch, desk, figures);
		return Future<Optional<Void>>();
	case Part::Server:
		return serve(desk, figures, failures);
	case Part::MultipleTesters:
		setupRunLoopProfiler();
		return test(desk,
		            TEST_TYPE_FROM_FILE,
		            figures.testOnServers ? TEST_ON_SERVERS : TEST_ON_TESTERS,
		            figures.testers);
	case Part::Test:
		TraceEvent("NonSimulationTest").detail("TestFile", desk.testFile);
		return testWatched(desk, TEST_TYPE_FROM_FILE, TEST_HERE, 1);
	case Part::ConsistencyCheck:
		return testWatched(desk, TEST_TYPE_CONSISTENCY_CHECK, TEST_HERE, 1);
	case Part::UrgentConsistencyCheck:
		return testWatched(desk, TEST_TYPE_CONSISTENCY_CHECK_URGENT, TEST_ON_TESTERS, figures.testers);
	case Part::UnitTests:
		return testUnits(desk);
	case Part::CreateTemplateDatabase:
		createTemplateDatabase();
		return Future<Optional<Void>>();
	case Part::NetworkTestClient:
		return perform(networkTestClient(desk.testServers));
	case Part::NetworkTestServer:
		return perform(networkTestServer());
	case Part::Restore:
		return perform(restoreWorker(desk.connection, desk.localities, desk.dataFolder));
	case Part::CheckIntegrity:
		return perform(KVFileCheck(desk.storeFile, true));
	case Part::GenerateChecksums:
		return generateChecksums(desk.storeFile);
	case Part::FlowProcess:
		return runProcess(desk, figures);
	case Part::DumpFile:
		return perform(KVFileDump(desk.storeFile));
	case Part::ChangeClusterKey: {
		const Key replacement(desk.newClusterKey);
		const Key current = desk.connection->getConnectionString().clusterKey();
		return perform(coordChangeClusterKey(desk.dataFolder, replacement, current));
	}
	case Part::SearchMutations:
	case Part::SkipListTest:
	case Part::FlowTest:
	case Part::VersionedMapTest:
		return Future<Optional<Void>>();
	}
	UNREACHABLE();
}

void playAlone(Part role) {
	switch (role) {
	case Part::SkipListTest:
		skipListTest();
		break;
	case Part::FlowTest:
		dsltest();
		break;
	case Part::VersionedMapTest:
		versionedMapTest();
		break;
	default:
		return;
	}
	flushAndExit(FDB_EXIT_SUCCESS);
}

int conclude(Part role, const Future<Optional<Void>>& performed, double start, double startNow) {
	const bool hasFailed =
	    performed.isValid() && performed.isReady() && !performed.isError() && !performed.get().present();
	const int unseed = noUnseed ? 0 : deterministicRandom()->randomInt(0, 100001);
	TraceEvent("ElapsedTime")
	    .detail("SimTime", now() - startNow)
	    .detail("RealTime", timer() - start)
	    .detail("RandomUnseed", unseed);
	if (role != Part::Simulation) {
		return hasFailed ? FDB_EXIT_ERROR : FDB_EXIT_SUCCESS;
	}
	printf("Unseed: %d\n", unseed);
	printf("Elapsed: %f simsec, %f real seconds\n", now() - startNow, timer() - start);
	const unsigned long errors = TraceEvent::CountEventsLoggedAt(SevError);
	if (errors > 0) {
		printf("%lu SevError events logged\n", errors);
	}
	return errors > 0 || hasFailed ? FDB_EXIT_ERROR : FDB_EXIT_SUCCESS;
}

[[maybe_unused]] void launch(int argc, char** argv) {
	platformInit();
	registerCrashHandler();
	buffer(_IOLBF, BUFSIZ);
	registerThreadForProfiling();

	Desk desk;
	const CrustaceanLaunch* launch = begin(desk, argc, argv);
	const CrustaceanLaunchFigures figures = crustacean_launch_figures(launch);
	const Part role = figures.role;
	const bool isSimulated = role == Part::Simulation;
	if (isSimulated) {
		printf("Random seed is %u...\n", figures.seed);
		bindDeterministicRandomToOpenssl();
	}
	if (desk.machine.present()) {
		printf("ZoneId set to %s, dcId to %s\n", printable(desk.machine).c_str(), printable(desk.datacenter).c_str());
	}
	setThreadLocalDeterministicRandomSeed(figures.seed);
	enableBuggify(figures.buggify, BuggifyType::General);
	enableFaultInjection(figures.faultInjection);
	setKnobs(desk, figures);
	crustacean_launch_check_memory(launch, FLOW_KNOBS->PAGE_CACHE_4K);
	playAlone(role);

	CoroThreadPool::init();
	TraceEvent::setNetworkThread();
	std::vector<Future<Void>> failures;
	if (isSimulated || role == Part::CreateTemplateDatabase) {
		startSimulation(launch, desk, figures);
	} else {
		failures = startNetwork(argv[0], launch, desk, figures);
	}
	const double start = timer(), startNow = now();
	announce(desk, figures, joined(std::vector<std::string>(argv, argv + argc)));
	Error::init();
	std::set_new_handler(&platform::outOfMemory);
	const Future<Void> memoryMonitor = startMemoryUsageMonitor(figures.memory);
	setMemoryQuota(figures.virtualMemory);
	const Future<Optional<Void>> performed = play(launch, desk, figures, failures);
	flushAndExit(conclude(role, performed, start, startNow));
}

} // namespace

extern "C" {
uint64_t crustacean_launch_protocol() {
	return currentProtocolVersion().version();
}
void crustacean_launch_say(CrustaceanKey text) {
	fwrite(text.first, 1, text.count, stdout);
}
void crustacean_launch_complain(CrustaceanKey text) {
	fwrite(text.first, 1, text.count, stderr);
}
[[noreturn]] void crustacean_launch_leave(CrustaceanLaunchEnding ending) {
	flushAndExit(ending == CrustaceanLaunchEnding::Fine ? FDB_EXIT_SUCCESS : FDB_EXIT_ERROR);
	UNREACHABLE();
}
void crustacean_launch_probes(CrustaceanKey name) {
	probe::ICodeProbe::printProbesJSON({ textOf(name) });
}
CrustaceanOutcome crustacean_launch_take(CrustaceanLaunchDesk* desk,
                                         CrustaceanLaunchTopic topic,
                                         CrustaceanKey name,
                                         CrustaceanKey value) {
	return attempted([&] { take(*desk, topic, textOf(name), textOf(value)); });
}
CrustaceanOutcome crustacean_launch_connect(CrustaceanLaunchDesk* desk,
                                            CrustaceanLaunchConnection connection,
                                            CrustaceanKey seed) {
	return attempted([&] { desk->connection = connect(desk->clusterFile, connection, textOf(seed)); });
}
Standalone<StringRef>* crustacean_launch_cluster_key(CrustaceanLaunchDesk* desk) {
	return new Standalone<StringRef>(desk->connection->getConnectionString().clusterKey());
}
CrustaceanOutcome crustacean_launch_own_address(CrustaceanLaunchDesk* desk, CrustaceanAddress* address) {
	return attempted([&] {
		*address = toCrustacean(NetworkAddress(desk->connection->getConnectionString().determineLocalSourceIP(), 0));
	});
}
int32_t crustacean_launch_resolve(CrustaceanLaunchDesk*, CrustaceanKey hostname, CrustaceanAddress* address) {
	const Optional<NetworkAddress> resolved = Hostname::parse(textOf(hostname)).resolveBlocking();
	*address = toCrustacean(resolved.present() ? resolved.get() : NetworkAddress());
	return resolved.present();
}
void crustacean_launch_open(CrustaceanLaunchDesk* desk, CrustaceanAddress address, CrustaceanAddress listened) {
	if (desk->doorways++ == 0) {
		desk->publicAddresses.address = toNetworkAddress(address);
		desk->listenAddresses.address = toNetworkAddress(listened);
	} else {
		desk->publicAddresses.secondaryAddress = toNetworkAddress(address);
		desk->listenAddresses.secondaryAddress = toNetworkAddress(listened);
	}
}
CrustaceanOutcome crustacean_launch_folders(CrustaceanKey path, void* names, void (*add)(void*, CrustaceanKey)) {
	return attempted([&] { list(platform::listDirectories(textOf(path)), names, add); });
}
CrustaceanOutcome crustacean_launch_files(CrustaceanKey path, void* names, void (*add)(void*, CrustaceanKey)) {
	return attempted([&] { list(platform::listFiles(textOf(path)), names, add); });
}
CrustaceanOutcome crustacean_launch_absolute(CrustaceanKey path) {
	return attempted([&] { return new Standalone<StringRef>(StringRef(abspath(textOf(path)))); });
}
CrustaceanOutcome crustacean_launch_erase(CrustaceanKey path) {
	return attempted([&] { platform::eraseDirectoryRecursive(textOf(path)); });
}
CrustaceanOutcome crustacean_launch_create(CrustaceanKey path) {
	return attempted([&] { platform::createDirectory(textOf(path)); });
}
CrustaceanOutcome crustacean_launch_delete(CrustaceanKey path) {
	return attempted([&] { deleteFile(textOf(path)); });
}
CrustaceanOutcome crustacean_launch_rename(CrustaceanKey from, CrustaceanKey to) {
	return attempted([&] { renameFile(textOf(from), textOf(to)); });
}
}

#ifndef CRUSTACEAN_SHADOW
int main(int argc, char* argv[]) {
#ifdef ENABLE_SAMPLING
	ActorLineageSet _;
#endif
	try {
		launch(argc, argv);
	} catch (Error& error) {
		fprintf(stderr, "Error: %s\n", error.what());
		TraceEvent(SevError, "MainError").error(error);
		flushAndExit(FDB_EXIT_MAIN_ERROR);
	} catch (boost::system::system_error& error) {
		ASSERT_WE_THINK(false);
		fprintf(stderr, "boost::system::system_error: %s (%d)", error.what(), error.code().value());
		TraceEvent(SevError, "MainError").error(unknown_error()).detail("RootException", error.what());
		flushAndExit(FDB_EXIT_MAIN_EXCEPTION);
	} catch (std::exception& error) {
		fprintf(stderr, "std::exception: %s\n", error.what());
		TraceEvent(SevError, "MainError").error(unknown_error()).detail("RootException", error.what());
		flushAndExit(FDB_EXIT_MAIN_EXCEPTION);
	}
}
#endif
