#pragma once
#include "CrustaceanWishes.h"

enum class CrustaceanAspect : int32_t {
	Nothing,
	TraceDirectory,
	TraceRollSize,
	TraceLogsSize,
	TraceFormat,
	TraceIdentifier,
	TraceLogGroup,
	TraceClock,
	TraceSuffix,
	TraceFromSetup,
	Knob,
	CertificatePath,
	CertificateBytes,
	AuthorityPath,
	AuthorityBytes,
	KeyPassword,
	KeyPath,
	KeyBytes,
	PeerRules,
	FaultInjection,
	FaultlessRun,
	SectionActivation,
	SectionFiring,
	Statistics,
	SupportedVersions,
	RunLoopProfiling,
	Tracer,
	SecondaryClient,
};

struct CrustaceanClientSetting {
	CrustaceanAspect aspect;
	int64_t number;
	CrustaceanKey text, value;
};

enum class CrustaceanTraceStep : int32_t { Nothing, AddAddress, Open };

extern "C" {
CrustaceanOutcome crustacean_client_setting_asked(int32_t option,
                                                  CrustaceanWishValue,
                                                  size_t longestIdentifier,
                                                  CrustaceanClientSetting*);
CrustaceanTraceStep crustacean_client_trace_step(int32_t isWanted,
                                                 int32_t isOpen,
                                                 int32_t hasAddress,
                                                 int32_t hasCluster);
}
