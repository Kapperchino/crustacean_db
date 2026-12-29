#pragma once
#include "CrustaceanFlow.h"

enum class CrustaceanWriteJudgment : int32_t { Wrong, Right };

class CrustaceanWriteCheckDesk {
public:
	virtual ~CrustaceanWriteCheckDesk() {}
	virtual Future<Void> committed() = 0;
	virtual void succeed() = 0;
	virtual void fail(const Error&) = 0;
	virtual size_t expect() = 0;
	virtual Future<Void> read(size_t position) = 0;
	virtual CrustaceanWriteJudgment judge(size_t position) = 0;
	virtual void praise() = 0;
	virtual void lament(const Error&) = 0;
};

Future<Void> crustaceanCheckWrites(CrustaceanWriteCheckDesk*);
