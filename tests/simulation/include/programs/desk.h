#pragma once
#include "CrustaceanBackupTool.h"
#include "fdbbackup/BackupTLSConfig.h"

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

inline BackupTLSConfig toSecurity(const CrustaceanToolDesk& desk) {
	BackupTLSConfig security;
	security.tlsCertPath = desk.certificates;
	security.tlsKeyPath = desk.key;
	security.tlsCAPath = desk.authorities;
	security.tlsPassword = desk.password;
	security.tlsVerifyPeers = desk.peers;
	security.blobCredentials = desk.credentials;
	return security;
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
	case CrustaceanGear::Certificates:
		desk->certificates = text;
		break;
	case CrustaceanGear::Key:
		desk->key = text;
		break;
	case CrustaceanGear::Peers:
		desk->peers = text;
		break;
	case CrustaceanGear::Password:
		desk->password = text;
		break;
	case CrustaceanGear::Authorities:
		desk->authorities = text;
		break;
	}
}
