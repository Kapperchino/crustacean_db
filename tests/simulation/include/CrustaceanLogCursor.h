#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbserver/LogSystem.h"

struct CrustaceanCursorHandle;

struct CrustaceanReaderTag {
	int32_t locality, id;
};
struct CrustaceanReaderPeek {
	int64_t begin;
	uint64_t cursor[2];
	int32_t sequence, sequenced, answerWhenEmpty, onlySpilled;
	CrustaceanReaderTag tag;
};
struct CrustaceanReaderPeekReply {
	CrustaceanKey contents;
	int64_t begin, end, popped, latest, committed;
	int32_t hasBegin, hasPopped, onlySpilled;
};

CrustaceanCursorHandle* shareCrustaceanCursor(const Reference<ILogSystem::IPeekCursor>&);
