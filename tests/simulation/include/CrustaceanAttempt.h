#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanAnswer {
	int32_t code, affirmative;
};

template <class Work>
int32_t crustaceanAttempt(Work work) {
	try {
		work();
		return error_code_success;
	} catch (Error& e) {
		return e.code();
	}
}

template <class Question>
CrustaceanAnswer crustaceanAsk(Question question) {
	try {
		return { error_code_success, question() };
	} catch (Error& e) {
		return { e.code(), 0 };
	}
}

template <class Start>
CrustaceanOperation* crustaceanBegin(Start start) {
	try {
		return start();
	} catch (Error& e) {
		return toOperation(Future<Void>(e));
	}
}
