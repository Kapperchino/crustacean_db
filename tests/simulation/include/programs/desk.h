#pragma once
#include "CrustaceanBackupTool.h"
#include "flow/network.h"

extern Optional<std::string> fileBackupAgentProxy;
extern bool g_crashOnError;

inline std::vector<CrustaceanKey> toWords(int argc, char* argv[]) {
	std::vector<CrustaceanKey> words;
	for (int at = 0; at < argc; ++at) {
		words.push_back(toCrustacean(StringRef(reinterpret_cast<const uint8_t*>(argv[at]), strlen(argv[at]))));
	}
	return words;
}

inline std::string toLine(int argc, char* argv[]) {
	std::string line;
	for (int at = 0; at < argc; ++at) {
		line += (at ? " " : "") + std::string(argv[at]);
	}
	return line;
}

inline void provideCredentials(const CrustaceanToolDesk& desk) {
	auto files = static_cast<std::vector<std::string>*>((void*)g_network->global(INetwork::enBlobCredentialFiles));
	if (files) {
		files->insert(files->end(), desk.credentials.begin(), desk.credentials.end());
	}
}

inline void equip(CrustaceanToolDesk* desk, CrustaceanToolGear gear) {
	std::string text = toRef(gear.text).toString();
	switch (gear.gear) {
	case CrustaceanGear::Crash:
		g_crashOnError = true;
		break;
	case CrustaceanGear::Trace:
		desk->traces = true;
		break;
	case CrustaceanGear::TraceDirectory:
		desk->traceDirectory = text;
		break;
	case CrustaceanGear::TraceFormat:
		desk->traceFormat = text;
		break;
	case CrustaceanGear::TraceGroup:
		desk->traceGroup = text;
		break;
	case CrustaceanGear::Memory:
		desk->memory = gear.number;
		break;
	case CrustaceanGear::VirtualMemory:
		desk->virtualMemory = gear.number;
		break;
	case CrustaceanGear::Knob:
		desk->knobs.emplace_back(toRef(gear.name).toString(), text);
		break;
	case CrustaceanGear::Locality:
		desk->localities.set(Standalone<StringRef>(toRef(gear.name)), Standalone<StringRef>(text));
		break;
	case CrustaceanGear::Credentials:
		desk->credentials.push_back(text);
		break;
	case CrustaceanGear::AgentProxy:
		desk->proxy = text;
		fileBackupAgentProxy = text;
		break;
	case CrustaceanGear::Proxy:
		desk->proxy = text;
		break;
	}
}
