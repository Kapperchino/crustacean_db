#include "CrustaceanFlow.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/GlobalConfig.actor.h"
#include "fdbclient/Tuple.h"
#include "fdbrpc/LoadBalance.actor.h"

enum class CrustaceanSettingKind : int32_t { Nothing, Text, Integer, Boolean, Single, Double, Stamp };
struct CrustaceanSetting {
	CrustaceanKey text;
	int64_t integer;
	double real;
	CrustaceanSettingKind kind;
};
struct CrustaceanNamedSetting {
	CrustaceanKey name;
	CrustaceanSetting setting;
};
struct CrustaceanSettingChange {
	CrustaceanKey first, second;
	uint8_t kind;
};
struct CrustaceanSettingRecord {
	CrustaceanItems<CrustaceanSettingChange> changes;
	int64_t version;
};
struct CrustaceanSettingsPatience {
	double first, growth, longest;
};

struct CrustaceanSettingsDoor {
	static DatabaseContext* database(GlobalConfig* config) { return config->cx; }
	static Future<Void> renewed(GlobalConfig* config) { return config->dbInfoChanged.onTrigger(); }
	static void open(GlobalConfig* config) { config->initialized.send(Void()); }
	static void announce(GlobalConfig* config) { config->configChanged.trigger(); }
	static void tell(GlobalConfig* config, const KeyRef& name, const std::optional<std::any>& value) {
		const auto listener = config->callbacks.find(name);
		if (listener != config->callbacks.end()) {
			listener->second(value);
		}
	}
};

namespace {

Reference<ConfigValue> toValue(const CrustaceanSetting& setting) {
	Arena arena;
	std::any value;
	switch (setting.kind) {
	case CrustaceanSettingKind::Nothing:
		break;
	case CrustaceanSettingKind::Text:
		value = StringRef(arena, toRef(setting.text));
		break;
	case CrustaceanSettingKind::Integer:
		value = setting.integer;
		break;
	case CrustaceanSettingKind::Boolean:
		value = bool(setting.integer);
		break;
	case CrustaceanSettingKind::Single:
		value = float(setting.real);
		break;
	case CrustaceanSettingKind::Double:
		value = setting.real;
		break;
	case CrustaceanSettingKind::Stamp:
		value = TupleVersionstamp(toRef(setting.text));
		break;
	}
	return makeReference<ConfigValue>(std::move(arena), std::move(value));
}

Value describe(const GlobalConfigRefreshReply& reply) {
	BinaryWriter writer(Unversioned());
	writer << reply.version << int32_t(reply.result.size());
	for (const auto& row : reply.result) {
		writer << StringRef(row.key) << StringRef(row.value);
	}
	return writer.toValue();
}

void collectSetting(void* found, CrustaceanSetting setting) {
	*static_cast<Reference<ConfigValue>*>(found) = toValue(setting);
}

void collectNamed(void* found, CrustaceanNamedSetting named) {
	const Reference<ConfigValue> value = toValue(named.setting);
	const KeyRef name(value->arena, toRef(named.name));
	static_cast<std::map<KeyRef, Reference<ConfigValue>>*>(found)->emplace(name, value);
}

} // namespace

extern "C" {
CrustaceanSettings* crustacean_settings_open();
void crustacean_settings_close(CrustaceanSettings*);
uint64_t crustacean_settings_follow(const CrustaceanSettings*,
                                    GlobalConfig*,
                                    const ClientDBInfo*,
                                    CrustaceanCompletion);
void crustacean_settings_find(const CrustaceanSettings*, CrustaceanKey name, CrustaceanCollector<CrustaceanSetting>);
void crustacean_settings_within(const CrustaceanSettings*, CrustaceanSpan, CrustaceanCollector<CrustaceanNamedSetting>);

CrustaceanSettingsPatience crustacean_settings_host_patience() {
	return { CLIENT_KNOBS->GLOBAL_CONFIG_REFRESH_BACKOFF,
		     CLIENT_KNOBS->BACKOFF_GROWTH_RATE,
		     CLIENT_KNOBS->GLOBAL_CONFIG_REFRESH_MAX_BACKOFF };
}
CrustaceanOperation* crustacean_settings_host_connected(GlobalConfig* config) {
	return toOperation(guarded([&] { return CrustaceanSettingsDoor::database(config)->onConnected(); }));
}
CrustaceanOperation* crustacean_settings_host_snapshot(GlobalConfig* config, int64_t known) {
	return toOperation(guarded([&] {
		DatabaseContext* database = CrustaceanSettingsDoor::database(config);
		return Future<Value>(map(timeoutError(basicLoadBalance(database->getGrvProxies(UseProvisionalProxies::False),
		                                                       &GrvProxyInterface::refreshGlobalConfig,
		                                                       GlobalConfigRefreshRequest{ known }),
		                                      CLIENT_KNOBS->GLOBAL_CONFIG_REFRESH_TIMEOUT),
		                         [](const GlobalConfigRefreshReply& reply) { return describe(reply); }));
	}));
}
void crustacean_settings_host_history(const ClientDBInfo* information,
                                      CrustaceanCollector<CrustaceanSettingRecord> records) {
	for (const VersionHistory& record : information->history) {
		std::vector<CrustaceanSettingChange> changes;
		for (const MutationRef& change : record.mutations) {
			changes.push_back({ toCrustacean(change.param1), toCrustacean(change.param2), change.type });
		}
		records({ { changes.data(), changes.size() }, record.version });
	}
}
CrustaceanOperation* crustacean_settings_host_renewed(GlobalConfig* config) {
	return toOperation(CrustaceanSettingsDoor::renewed(config));
}
CrustaceanOutcome crustacean_settings_host_tell(GlobalConfig* config, CrustaceanNamedSetting named) {
	return attempted([&] {
		const Reference<ConfigValue> value = toValue(named.setting);
		CrustaceanSettingsDoor::tell(config,
		                             toRef(named.name),
		                             named.setting.kind == CrustaceanSettingKind::Nothing
		                                 ? std::nullopt
		                                 : std::optional<std::any>(value->value));
	});
}
void crustacean_settings_host_doubt(CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "GlobalConfigTupleParseError").detail("What", toError(fault).what());
}
void crustacean_settings_host_complain(CrustaceanOutcome fault) {
	TraceEvent("GlobalConfigUpdaterError").error(toError(fault));
}
void crustacean_settings_host_open(GlobalConfig* config) {
	DatabaseContext* database = CrustaceanSettingsDoor::database(config);
	database->addref();
	CrustaceanSettingsDoor::open(config);
	database->delref();
}
void crustacean_settings_host_announce(GlobalConfig* config) {
	CrustaceanSettingsDoor::announce(config);
}
}

GlobalConfig::GlobalConfig(DatabaseContext* cx) : cx(cx), lastUpdate(0), settings(crustacean_settings_open()) {}
GlobalConfig::~GlobalConfig() {
	crustacean_settings_close(settings);
}

const Reference<ConfigValue> GlobalConfig::get(KeyRef name) {
	Reference<ConfigValue> found;
	crustacean_settings_find(settings, toCrustacean(name), { &found, collectSetting });
	return found;
}
const std::map<KeyRef, Reference<ConfigValue>> GlobalConfig::get(KeyRangeRef range) {
	std::map<KeyRef, Reference<ConfigValue>> found;
	crustacean_settings_within(
	    settings, { toCrustacean(range.begin), toCrustacean(range.end) }, { &found, collectNamed });
	return found;
}

Future<Void> GlobalConfig::updater(GlobalConfig* const& self, const ClientDBInfo* const& dbInfo) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_settings_follow(self->settings, self, dbInfo, c); });
}
