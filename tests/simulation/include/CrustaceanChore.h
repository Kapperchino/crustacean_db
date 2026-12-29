#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

class CrustaceanChore : NonCopyable {
public:
	virtual ~CrustaceanChore() {}
	virtual CrustaceanOperation* listen(size_t call) = 0;
	virtual bool answer(size_t call) = 0;
};

extern "C" uint64_t crustacean_chore_hold(CrustaceanChore*, CrustaceanCompletion, size_t calls);

inline Future<Void> crustaceanServe(CrustaceanChore* desk, size_t calls) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_chore_hold(desk, completion, calls); });
}

template <class Next, class Act>
class CrustaceanChoreRounds final : public CrustaceanChore {
public:
	CrustaceanChoreRounds(Next next, Act act) : next(std::move(next)), act(std::move(act)) {}

	CrustaceanOperation* listen(size_t) override {
		return awaited(guarded([&]() -> Future<Void> { return next(); }));
	}
	bool answer(size_t) override { return act(); }

private:
	Next next;
	Act act;
};

template <class Next, class Act>
Future<Void> crustaceanRounds(Next next, Act act) {
	return crustaceanServe(new CrustaceanChoreRounds<Next, Act>(std::move(next), std::move(act)), 1);
}

template <class Request, class Answer>
class CrustaceanChoreCounter final : public CrustaceanChore {
public:
	CrustaceanChoreCounter(FutureStream<Request> requests, Answer reply) : requests(requests), reply(std::move(reply)) {}

	CrustaceanOperation* listen(size_t) override { return new CrustaceanIncoming<Request>(requests, request); }
	bool answer(size_t) override {
		reply(std::exchange(request, Optional<Request>()).get());
		return true;
	}

private:
	const FutureStream<Request> requests;
	Answer reply;
	Optional<Request> request;
};

template <class Request, class Answer>
Future<Void> crustaceanCounter(FutureStream<Request> requests, Answer reply) {
	return crustaceanServe(new CrustaceanChoreCounter<Request, Answer>(requests, std::move(reply)), 1);
}
