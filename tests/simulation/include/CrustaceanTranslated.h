#pragma once
#include "CrustaceanFlow.h"
#include "flow/genericactors.actor.h"

template <class T, class Encode>
class CrustaceanTranslated final : public CrustaceanOperation {
public:
	CrustaceanTranslated(Future<T> future, Encode translate)
	  : future(future), translate(translate), finished(toOperation(success(future))) {}

	CrustaceanOutcome outcome() override {
		CrustaceanOutcome outcome = finished->outcome();
		if (outcome.state == CrustaceanState::Ready) {
			outcome.value = translate(future.get());
		}
		return outcome;
	}

	void listen(CrustaceanWaker* waker) override { finished->listen(waker); }

private:
	Future<T> future;
	Encode translate;
	std::unique_ptr<CrustaceanOperation> finished;
};

template <class T, class Encode>
CrustaceanOperation* toTranslated(Future<T> future, Encode translate) {
	return new CrustaceanTranslated<T, Encode>(future, translate);
}

template <class T>
uint64_t toBox(const T& value) {
	return reinterpret_cast<uint64_t>(new T(value));
}
