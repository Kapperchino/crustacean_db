#include "CrustaceanConsole.h"
#include "CrustaceanManagement.h"
#include "fdbcli/FlowLineNoise.h"
#include "fdbcli/fdbcli.actor.h"
#include "fdbclient/BuildFlags.h"
#include "fdbclient/ClusterConnectionFile.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/MultiVersionTransaction.h"
#include "fdbclient/Status.h"
#include "fdbclient/StatusClient.h"
#include "fdbclient/TenantManagement.actor.h"
#include "fdbclient/versions.h"
#include "flow/ApiVersion.h"
#include "fdbclient/ConsistencyScanInterface.actor.h"
#include "fdbclient/Schemas.h"
#include "flow/Hostname.h"
#include "flow/Platform.h"
#include "flow/SystemMonitor.h"
#include "flow/TLSConfig.actor.h"
#include "flow/ThreadHelper.actor.h"
#include "flow/genericactors.actor.h"
#include <signal.h>
#include "flow/actorcompiler.h"

#define API ((IClientApi*)MultiVersionApi::api)

extern const char* getSourceVersion();
extern TLSConfig tlsConfig;

using namespace fdb_cli;
using Choice = CrustaceanConsoleChoice;
using Tokens = std::vector<StringRef>;

struct CrustaceanConsoleOutfit {
	std::map<Choice, std::string> given;
	std::vector<std::pair<std::string, std::string>> knobs;

	bool has(Choice choice) const { return given.count(choice) > 0; }
	std::string text(Choice choice) const { return has(choice) ? given.at(choice) : std::string(); }
};

struct CrustaceanConsole {
	Reference<ClusterConnectionFile> clusterFile;
	LineNoise& typist;
	bool isGiven;
	Database local;
	Reference<IDatabase> cluster, configuration;
	Reference<ITenant> tenant;
	Optional<TenantMapEntry> tenantEntry;
	std::map<std::string, StorageServerInterface> storages;
};

void fdb_cli::arrayGenerator(const char* text, const char* line, const char** options, std::vector<std::string>& found) {
	for (; *options; ++options) {
		if (!strncmp(*options, text, strlen(text))) {
			found.push_back(format("%s%s ", line, *options));
		}
	}
}

namespace {

class Alarm final : public SAV<Void>, public FastAllocated<Alarm> {
public:
	using FastAllocated<Alarm>::operator new;
	using FastAllocated<Alarm>::operator delete;

	explicit Alarm(CrustaceanConsoleAlarm* alarm) : SAV<Void>(1, 0), alarm(alarm) {}
	~Alarm() { crustacean_console_forget(alarm); }
	void cancel() override { crustacean_console_silence(alarm); }
	void destroy() override { delete this; }

private:
	CrustaceanConsoleAlarm* alarm;
};

struct Errand {
	Standalone<VectorRef<StringRef>> words;
	Reference<ITransaction> transaction;
	Future<Void> alarm;
	Version version;
	bool isOpen;

	explicit Errand(const CrustaceanConsoleErrand& errand)
	  : alarm(errand.alarm ? Future<Void>(new Alarm(errand.alarm)) : Future<Void>()), version(errand.version),
	    isOpen(errand.isOpen) {
		if (errand.transaction) {
			transaction = toThreaded(errand.transaction);
		}
		for (size_t at = 0; at < errand.words.count; ++at) {
			words.push_back_deep(words.arena(), toRef(errand.words.first[at]));
		}
	}
	Tokens tokens() const { return Tokens(words.begin(), words.end()); }
};

using Command = Future<bool> (*)(CrustaceanConsole&, Errand&);

Future<bool> audit(CrustaceanConsole& console, Errand& errand) {
	const Tokens tokens = errand.tokens();
	const bool isCancelling = tokens.size() > 1 && tokencmp(tokens[1], "cancel");
	return map(auditStorageCommandActor(console.clusterFile, tokens), [isCancelling](const UID& id) {
		if (id.isValid()) {
			printf("%s audit: %s\n", isCancelling ? "Cancelled" : "Started", id.toString().c_str());
		}
		return id.isValid();
	});
}

#define ON_CLUSTER(actor) [](CrustaceanConsole& at, Errand& errand) { return actor(at.cluster, errand.tokens()); }
#define ON_LOCAL(actor) [](CrustaceanConsole& at, Errand& errand) { return actor(at.local, errand.tokens()); }
#define ON_TENANT(actor)                                                                                               \
	[](CrustaceanConsole& at, Errand& errand) { return actor(at.local, at.tenantEntry, errand.tokens()); }

const std::map<std::string, Command> commands = {
	{ "audit_storage", &audit },
	{ "blobkey", ON_TENANT(blobKeyCommandActor) },
	{ "blobrange", ON_TENANT(blobRangeCommandActor) },
	{ "blobrestore", ON_LOCAL(blobRestoreCommandActor) },
	{ "changefeed",
	  [](CrustaceanConsole& at, Errand& errand) {
	      return changeFeedCommandActor(at.local, at.tenantEntry, errand.tokens(), errand.alarm);
	  } },
	{ "checkall", ON_LOCAL(checkallCommandActor) },
	{ "configuretenant", ON_CLUSTER(tenantCommandForwarder) },
	{ "createtenant", ON_CLUSTER(tenantCommandForwarder) },
	{ "deletetenant", ON_CLUSTER(tenantCommandForwarder) },
	{ "get_audit_status", ON_LOCAL(getAuditStatusCommandActor) },
	{ "getall",
	  [](CrustaceanConsole& at, Errand& errand) {
	      return getallCommandActor(at.local, errand.tokens(), errand.version);
	  } },
	{ "getlocation", ON_LOCAL(getLocationCommandActor) },
	{ "gettenant", ON_CLUSTER(tenantCommandForwarder) },
	{ "hotrange",
	  [](CrustaceanConsole& at, Errand& errand) {
	      return hotRangeCommandActor(at.local, at.cluster, errand.tokens(), &at.storages);
	  } },
	{ "listtenants", ON_CLUSTER(tenantCommandForwarder) },
	{ "location_metadata", ON_LOCAL(locationMetadataCommandActor) },
	{ "metacluster", ON_CLUSTER(metaclusterCommand) },
	{ "rangeconfig", ON_LOCAL(rangeConfigCommandActor) },
	{ "renametenant", ON_CLUSTER(tenantCommandForwarder) },
	{ "status",
	  [](CrustaceanConsole& at, Errand& errand) {
	      return statusCommandActor(at.cluster, at.local, errand.tokens(), at.isGiven);
	  } },
	{ "tenant", ON_CLUSTER(tenantCommand) },
	{ "tenantgroup", ON_CLUSTER(tenantGroupCommand) },
};

void say(CrustaceanKey text) {
	fwrite(toRef(text).begin(), 1, toRef(text).size(), stdout);
}
void complain(CrustaceanKey text) {
	fwrite(toRef(text).begin(), 1, toRef(text).size(), stderr);
}
void flush() {
	fflush(stdout);
}

CrustaceanBackupTransaction* begin(CrustaceanConsole* console, CrustaceanConsolePlace place) {
	switch (place) {
	case CrustaceanConsolePlace::Cluster:
		return toBackupTransaction(console->cluster->createTransaction());
	case CrustaceanConsolePlace::Configuration:
		return toBackupTransaction(console->configuration->createTransaction());
	case CrustaceanConsolePlace::Tenant:
		return toBackupTransaction(console->tenant->createTransaction());
	}
	UNREACHABLE();
}

CrustaceanOperation* enterTenant(CrustaceanConsole* console, CrustaceanKey text) {
	const TenantName name(toRef(text));
	return toOperation(guarded([&] {
		return map(TenantAPI::tryGetTenant(console->cluster, name),
		           [console, name](const Optional<TenantMapEntry>& entry) {
			           if (entry.present()) {
				           console->tenant = console->cluster->openTenant(name);
				           console->tenantEntry = entry;
			           }
			           return int(entry.present());
		           });
	}));
}
void leaveTenant(CrustaceanConsole* console) {
	console->tenant = Reference<ITenant>();
	console->tenantEntry = Optional<TenantMapEntry>();
}

CrustaceanOperation* readLine(CrustaceanConsole* console, CrustaceanKey prompt) {
	return toOperation(map(console->typist.read(toRef(prompt).toString()), [](const Optional<std::string>& line) {
		return line.present() ? Optional<Value>(Value(StringRef(line.get()))) : Optional<Value>();
	}));
}
void remember(CrustaceanConsole* console, CrustaceanKey line) {
	console->typist.historyAdd(toRef(line).toString());
}

CrustaceanOperation* interrupted() {
	return toOperation(LineNoise::onKeyboardInterrupt());
}
CrustaceanOperation* connected(CrustaceanConsole* console) {
	return toOperation(console->local->onConnected());
}

void showBriefly(const StatusObject& status) {
	printf("\n");
	printStatus(status, StatusClient::MINIMAL, true);
	printf("\n");
}

Void showFetched(const Optional<Value>& status) {
	if (status.present()) {
		json_spirit::mValue document;
		json_spirit::read_string(status.get().toString(), document);
		showBriefly(StatusObject(document.get_obj()));
	} else {
		fprintf(stderr, "ERROR: Failed to get status json from the cluster\n");
	}
	return Void();
}

Future<Void> fetchStatus(CrustaceanConsole* console) {
	Reference<ITransaction> transaction = console->cluster->createTransaction();
	if (!transaction->isValid()) {
		return map(StatusClient::statusFetcher(console->local), [](const StatusObject& status) {
			showBriefly(status);
			return Void();
		});
	}
	ThreadFuture<Optional<Value>> stored = transaction->get("\xff\xff/status/json"_sr);
	return holdWhile(transaction, holdWhile(stored, map(safeThreadFutureToFuture(stored), &showFetched)));
}

CrustaceanOperation* showStatus(CrustaceanConsole* console) {
	return toOperation(guarded([&] { return fetchStatus(console); }));
}

Standalone<StringRef>* letters(int32_t count) {
	return new Standalone<StringRef>(StringRef(deterministicRandom()->randomAlphaNumeric(count)));
}

CrustaceanOperation* reboot(CrustaceanConsole* console,
                            CrustaceanKey addresses,
                            CrustaceanConsoleExamination examination,
                            int32_t seconds) {
	const bool isThorough = examination == CrustaceanConsoleExamination::Thorough;
	return toOperation(guarded(
	    [&] { return safeThreadFutureToFuture(console->cluster->rebootWorker(toRef(addresses), isThorough, seconds)); }));
}
CrustaceanOperation* snapshot(CrustaceanConsole* console, CrustaceanKey id, CrustaceanKey command) {
	return toOperation(
	    guarded([&] { return safeThreadFutureToFuture(console->cluster->createSnapshot(toRef(id), toRef(command))); }));
}
CrustaceanOperation* recoverInto(CrustaceanConsole* console, CrustaceanKey datacenter) {
	return toOperation(guarded(
	    [&] { return safeThreadFutureToFuture(console->cluster->forceRecoveryWithDataLoss(toRef(datacenter))); }));
}
CrustaceanOperation* advance(CrustaceanConsole* console, int64_t version) {
	return toOperation(guarded([&] { return advanceVersion(console->local, version); }));
}
CrustaceanOperation* sampling(CrustaceanConsole* console) {
	Database database = console->local;
	return toOperation(guarded([&] {
		return map(database->globalConfig->onInitialized(), [database](const Void&) {
			const double rate = database->globalConfig->get<double>(fdbClientInfoTxnSampleRate,
			                                                        std::numeric_limits<double>::infinity());
			const int64_t size = database->globalConfig->get<int64_t>(fdbClientInfoTxnSizeLimit, -1);
			BinaryWriter writer(Unversioned());
			writer << rate << size;
			return writer.toValue();
		});
	}));
}

CrustaceanOutcome secondAddress(CrustaceanKey worker) {
	return attempted([&] {
		const auto interface = BinaryReader::fromStringRef<ClientWorkerInterface>(toRef(worker), IncludeVersion());
		return toKeptText(
		    interface.reboot.getEndpoint().addresses.secondaryAddress.map([](const NetworkAddress& address) -> Value {
			    return StringRef(address.toString());
		    }));
	});
}
CrustaceanOutcome partner(CrustaceanKey listing) {
	return attempted([&] {
		return toKeptText(decodeServerListValue(toRef(listing)).tssPairID.map([](const UID& id) {
			return BinaryWriter::toValue(id, Unversioned());
		}));
	});
}

ConsistencyScanInfo savedScan(CrustaceanKey stored) {
	return stored.count ? ObjectReader::fromStringRef<ConsistencyScanInfo>(toRef(stored), IncludeVersion())
	                     : ConsistencyScanInfo();
}
CrustaceanOutcome scanOf(CrustaceanKey stored, CrustaceanConsoleScan* found) {
	return attempted([&] {
		const ConsistencyScanInfo info = savedScan(stored);
		*found = { info.max_rate, info.target_interval, info.consistency_scan_enabled, info.restart };
	});
}
CrustaceanOutcome scanRecord(CrustaceanKey stored, CrustaceanConsoleScan scan) {
	return attempted([&] {
		ConsistencyScanInfo info = savedScan(stored);
		info.consistency_scan_enabled = scan.enabled;
		info.restart = scan.restart;
		info.max_rate = scan.ceiling;
		info.target_interval = scan.interval;
		return toKeptText(Value(ObjectWriter::toValue(info, IncludeVersion())));
	});
}
CrustaceanOutcome schema() {
	return attempted([] { return toKeptText(Value(JSONSchemas::clusterConfigurationSchema)); });
}
CrustaceanOutcome canonical(CrustaceanKey place) {
	return attempted([&] {
		const std::string text = toRef(place).toString();
		const bool isHostname = Hostname::isHostname(text);
		const std::string name =
		    isHostname ? Hostname::parse(text).toString() : NetworkAddress::parse(text).toString();
		return toKeptText(Value(StringRef(name)));
	});
}

CrustaceanOperation* perform(CrustaceanConsole* console, CrustaceanConsoleErrand raw) {
	Errand errand(raw);
	const std::string name = errand.words[0].toString();
	auto known = commands.find(name);
	if (known == commands.end()) {
		fprintf(stderr, "ERROR: Unknown command `%s'. Try `help'?\n", name.c_str());
		return toOperation(Future<int>(0));
	}
	return toOperation(guarded([&] {
		Future<int> performed = map(known->second(*console, errand), [](const bool& done) { return int(done); });
		return holdWhile(errand.words, performed);
	}));
}

int32_t showSavedStatus(CrustaceanKey path) {
	try {
		json_spirit::mValue value;
		json_spirit::read_string(readFileBytes(toRef(path).toString(), 10000000), value);
		printStatus(value.get_obj(), StatusClient::DETAILED, false, true);
		return 0;
	} catch (std::exception& error) {
		printf("Exception printing status: %s\n", error.what());
		return 1;
	} catch (Error& error) {
		printf("Error printing status: %d %s\n", error.code(), error.what());
		return 2;
	} catch (...) {
		printf("Unknown exception printing status.\n");
		return 3;
	}
}

CrustaceanConsoleSettings* receive(int argc, char* argv[], int32_t* status) {
	std::vector<CrustaceanKey> words;
	for (int at = 0; at < argc; ++at) {
		words.push_back(toCrustacean(StringRef(reinterpret_cast<const uint8_t*>(argv[at]), strlen(argv[at]))));
	}
	const std::string build = jsonBuildInformation(), clusterFile = platform::getDefaultClusterFilePath();
	const std::string source = getSourceVersion(), package = FDB_VT_PACKAGE_NAME, version = FDB_VT_VERSION;
	return crustacean_console_receive(words,
	                                  { toCrustacean(StringRef(package)),
	                                    toCrustacean(StringRef(version)),
	                                    toCrustacean(StringRef(source)),
	                                    toCrustacean(StringRef(build)),
	                                    toCrustacean(StringRef(clusterFile)),
	                                    currentProtocolVersion().version() },
	                                  &showSavedStatus,
	                                  &say,
	                                  &complain,
	                                  status);
}

void equip(CrustaceanConsoleOutfit* outfit, Choice choice, CrustaceanKey name, CrustaceanKey text) {
	if (choice == Choice::Knob) {
		outfit->knobs.emplace_back(toRef(name).toString(), toRef(text).toString());
	} else {
		outfit->given[choice] = toRef(text).toString();
	}
}

void chooseTraces(const CrustaceanConsoleOutfit& outfit) {
	if (!outfit.has(Choice::Trace)) {
		return;
	}
	const std::string directory = outfit.text(Choice::TraceDirectory);
	const std::string traceFormat = outfit.text(Choice::TraceFormat), group = outfit.text(Choice::TraceGroup);
	if (directory.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_ENABLE);
	} else {
		setNetworkOption(FDBNetworkOptions::TRACE_ENABLE, StringRef(directory));
	}
	if (!traceFormat.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_FORMAT, StringRef(traceFormat));
	}
	setNetworkOption(FDBNetworkOptions::ENABLE_SLOW_TASK_PROFILING);
	if (!group.empty()) {
		setNetworkOption(FDBNetworkOptions::TRACE_LOG_GROUP, StringRef(group));
	}
}

struct Secret {
	Choice choice;
	FDBNetworkOptions::Option option;
	const char* title;
};

void chooseSecurity(const CrustaceanConsoleOutfit& outfit, const Secret& secret) {
	const std::string text = outfit.text(secret.choice), password = outfit.text(Choice::TlsPassword);
	if (text.empty()) {
		return;
	}
	if (secret.choice == Choice::TlsKey && !password.empty()) {
		setNetworkOption(FDBNetworkOptions::TLS_PASSWORD, StringRef(password));
	}
	setNetworkOption(secret.option, StringRef(text));
}

bool secure(const CrustaceanConsoleOutfit& outfit) {
	const Secret secrets[] = {
		{ Choice::TlsCertificates, FDBNetworkOptions::TLS_CERT_PATH, "certificate path" },
		{ Choice::TlsAuthorities, FDBNetworkOptions::TLS_CA_PATH, "CA path" },
		{ Choice::TlsKey, FDBNetworkOptions::TLS_KEY_PATH, "key path" },
		{ Choice::TlsPeers, FDBNetworkOptions::TLS_VERIFY_PEERS, "peer verification" },
	};
	return std::all_of(std::begin(secrets), std::end(secrets), [&](const Secret& secret) {
		try {
			chooseSecurity(outfit, secret);
			return true;
		} catch (Error& error) {
			const std::string text = outfit.text(secret.choice);
			fprintf(stderr, "ERROR: cannot set TLS %s to `%s' (%s)\n", secret.title, text.c_str(), error.what());
			return false;
		}
	});
}

int describeSecurity() {
	printf("TLS Configuration:\n");
	printf("\tCertificate Path: %s\n", tlsConfig.getCertificatePathSync().c_str());
	printf("\tKey Path: %s\n", tlsConfig.getKeyPathSync().c_str());
	printf("\tCA Path: %s\n", tlsConfig.getCAPathSync().c_str());
	try {
		LoadedTLSConfig loaded = tlsConfig.loadSync();
		printf("\tPassword: %s\n", loaded.getPassword().empty() ? "Not configured" : "Exists, but redacted");
		printf("\n");
		loaded.print(stdout);
		return 0;
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code());
		printf("Use --log and look at the trace logs for more detailed information on the failure.\n");
		return 1;
	}
}

bool isSecuredAsNeeded(const ClusterConnectionString& connection) {
	const LoadedTLSConfig loaded = tlsConfig.loadSync();
	const bool isSecured =
	    !loaded.getCertificateBytes().empty() || !loaded.getKeyBytes().empty() || !loaded.getCABytes().empty();
	const auto& coordinators = connection.coords;
	const auto& names = connection.hostnames;
	return isSecured ||
	       !std::all_of(coordinators.begin(), coordinators.end(), [](const auto& at) { return at.isTLS(); }) ||
	       !std::all_of(names.begin(), names.end(), [](const auto& at) { return at.isTLS; });
}

std::string toLine(int argc, char* argv[]) {
	std::string line;
	for (int at = 0; at < argc; ++at) {
		line += (at ? " " : "") + std::string(argv[at]);
	}
	return line;
}

bool open(CrustaceanConsole& console, const CrustaceanConsoleOutfit& outfit, int apiVersion) {
	const std::string path = outfit.text(Choice::ClusterFile), location = console.clusterFile->getLocation();
	TraceEvent::setNetworkThread();
	try {
		console.local = Database::createDatabase(console.clusterFile, apiVersion, IsInternal::False);
		if (!console.isGiven) {
			printf("Using cluster file `%s'.\n", location.c_str());
		}
		console.cluster = API->createDatabase(path.c_str());
		console.configuration = API->createDatabase(path.c_str());
		console.configuration->setOption(FDBDatabaseOptions::USE_CONFIG_DATABASE);
		return true;
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code());
		printf("Unable to connect to cluster from `%s'\n", location.c_str());
		return false;
	}
}

void traceStart(const CrustaceanConsole& console, const std::string& commandLine) {
	TraceEvent("CLIProgramStart")
	    .setMaxEventLength(12000)
	    .detail("SourceVersion", getSourceVersion())
	    .detail("Version", FDB_VT_VERSION)
	    .detail("PackageName", FDB_VT_PACKAGE_NAME)
	    .detailf("ActualTime", "%lld", DEBUG_DETERMINISM ? 0 : time(nullptr))
	    .detail("ClusterFile", console.clusterFile->toString())
	    .detail("ConnectionString", console.clusterFile->getConnectionString().toString())
	    .setMaxFieldLength(10000)
	    .detail("CommandLine", commandLine)
	    .trackLatest("ProgramStart");
}

void complete(const std::string& text, std::vector<std::string>& found) {
	crustacean_console_complete(toCrustacean(StringRef(text)), &found, [](void* list, CrustaceanKey completion) {
		static_cast<std::vector<std::string>*>(list)->push_back(toRef(completion).toString());
	});
}

LineNoise::Hint hint(const std::string& text) {
	LineNoise::Hint hint;
	crustacean_console_hint(toCrustacean(StringRef(text)), &hint, [](void* hint, CrustaceanKey shown) {
		*static_cast<LineNoise::Hint*>(hint) = LineNoise::Hint(toRef(shown).toString(), 90, false);
	});
	return hint;
}

template <class Use>
void withHistory(const char* failure, const std::string& path, Use use) {
	try {
		use();
	} catch (Error& error) {
		TraceEvent(SevWarnAlways, failure).error(error).detail("Filename", path).GetLastError();
	}
}

Void announceExpiry(const Void&) {
	fprintf(stderr, "Specified timeout reached -- exiting...\n");
	return Void();
}

Future<Void> stopAfter(Future<int> performed, int seconds) {
	Future<Void> expired = seconds ? map(delay(seconds), &announceExpiry) : Future<Void>(Never());
	return map(errorOr(success(performed) || expired), [](const ErrorOr<Void>&) {
		API->stopNetwork();
		return Void();
	});
}

int converse(CrustaceanConsoleSettings* settings,
             const CrustaceanConsoleOutfit& outfit,
             Reference<ClusterConnectionFile> clusterFile,
             const std::string& commandLine) {
	const CrustaceanConsoleLimits limits = crustacean_console_limits(settings);
	API->selectApiVersion(limits.apiVersion);
	if (outfit.has(Choice::FutureProtocol)) {
		API->useFutureProtocolVersion();
	}
	API->setupNetwork();
	IKnobCollection::setupKnobs(outfit.knobs);
	IKnobCollection::getMutableGlobalKnobCollection().initialize(Randomize::False, IsSimulated::False);
	Future<Void> memoryUsageMonitor = startMemoryUsageMonitor(limits.memory);

	const bool isHinting = !outfit.has(Choice::WithoutHints);
	LineNoise typist(
	    &complete,
	    [isHinting](const std::string& text) { return isHinting ? hint(text) : LineNoise::Hint(); },
	    1000,
	    false);
	std::string history;
	withHistory("ErrorLoadingCliHistory", "<unknown>", [&] {
		history = joinPath(getUserHomeDirectory(), ".fdbcli_history");
		withHistory("ErrorLoadingCliHistory", history, [&] { typist.historyLoad(history); });
	});

	CrustaceanConsole console{ clusterFile, typist, outfit.has(Choice::Commands) };
	Future<int> performed = 1;
	if (open(console, outfit, limits.apiVersion)) {
		if (outfit.has(Choice::Trace)) {
			traceStart(console, commandLine);
		}
		const CrustaceanConsoleDesk desk = { &console,     &say,         &complain,  &flush,    &begin,
			                                 &enterTenant, &leaveTenant, &readLine,  &remember, &interrupted,
			                                 &connected,   &showStatus,  &letters,   &reboot,   &snapshot,
			                                 &recoverInto, &advance,     &sampling,  &secondAddress,
			                                 &partner,     &canonical,   &schema, &scanOf,
			                                 &scanRecord,  &perform };
		performed = CrustaceanActor<int>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_console_run(settings, desk, completion); });
	}
	performed = map(performed, [&](const int& status) {
		if (!history.empty()) {
			withHistory("ErrorSavingCliHistory", history, [&] { typist.historySave(history); });
		}
		return status;
	});
	Future<Void> stopped = stopAfter(performed, limits.timeout);
	API->runNetwork();
	return performed.isReady() ? performed.get() : 1;
}

} // namespace

int main(int argc, char** argv) {
	platformInit();
	Error::init();
	std::set_new_handler(&platform::outOfMemory);
	registerCrashHandler();

	struct sigaction act;
	sigemptyset(&act.sa_mask);
	act.sa_flags = 0;
	act.sa_handler = SIG_IGN;
	sigaction(SIGINT, &act, nullptr);

	const std::string commandLine = toLine(argc, argv);
	int32_t status = 0;
	CrustaceanConsoleSettings* settings = receive(argc, argv, &status);
	if (!settings) {
		return status;
	}
	CrustaceanConsoleOutfit outfit;
	crustacean_console_equip(settings, &outfit, &equip);
	chooseTraces(outfit);
	if (!secure(outfit)) {
		return 1;
	}
	try {
		setNetworkOption(FDBNetworkOptions::DISABLE_CLIENT_STATISTICS_LOGGING);
	} catch (Error& error) {
		fprintf(stderr, "ERROR: cannot disable logging client related information (%s)\n", error.what());
		return 1;
	}
	if (outfit.has(Choice::DescribeSecurity)) {
		return describeSecurity();
	}

	const auto resolved = ClusterConnectionFile::lookupClusterFileName(outfit.text(Choice::ClusterFile));
	Reference<ClusterConnectionFile> clusterFile;
	try {
		clusterFile = makeReference<ClusterConnectionFile>(resolved.first);
	} catch (Error& error) {
		if (error.code() == error_code_operation_cancelled) {
			throw;
		}
		fprintf(stderr, "%s\n", ClusterConnectionFile::getErrorString(resolved, error).c_str());
		return 1;
	}
	if (!isSecuredAsNeeded(clusterFile->getConnectionString())) {
		fprintf(stderr,
		        "ERROR: fdbcli is not configured with TLS, but all of the coordinators have TLS addresses.\n");
		return 1;
	}
	try {
		return converse(settings, outfit, clusterFile, commandLine);
	} catch (Error& error) {
		fprintf(stderr, "ERROR: %s (%d)\n", error.what(), error.code());
		return 1;
	}
}
