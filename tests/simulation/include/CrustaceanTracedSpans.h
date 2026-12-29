#pragma once
#include "CrustaceanBytes.h"

struct CrustaceanTracedSpanContext {
	uint64_t trace[2];
	uint64_t span;
};

struct CrustaceanTracedSpanAttribute {
	CrustaceanKey key, value;
};

struct CrustaceanTracedSpanEvent {
	CrustaceanKey name;
	double time;
	CrustaceanItems<CrustaceanTracedSpanAttribute> attributes;
};

struct CrustaceanTracedSpan {
	CrustaceanTracedSpanContext context;
	uint64_t parent;
	CrustaceanKey name;
	double begin, end;
	uint8_t kind, status;
	CrustaceanItems<CrustaceanTracedSpanContext> links;
	CrustaceanItems<CrustaceanTracedSpanEvent> events;
	CrustaceanItems<CrustaceanTracedSpanAttribute> attributes;
};

extern "C" void crustacean_span_pack(const CrustaceanTracedSpan*, CrustaceanCollector<CrustaceanKey> packet);
