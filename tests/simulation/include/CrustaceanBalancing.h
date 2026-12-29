#pragma once
#include "CrustaceanFlow.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbrpc/MultiInterface.h"
#include "fdbrpc/QueueModel.h"
#include "fdbrpc/TSSComparison.h"
#include "fdbrpc/fdbrpc.h"
#include "flow/BooleanParam.h"

FDB_BOOLEAN_PARAM(AtMostOnce);
FDB_BOOLEAN_PARAM(TriedAllOptions);

struct LoadBalancedReply {
	double penalty = 1.0;
	Optional<Error> error;
};
Optional<LoadBalancedReply> getLoadBalancedReply(const LoadBalancedReply* reply);
Optional<LoadBalancedReply> getLoadBalancedReply(const void*);

struct BasicLoadBalancedReply {
	int processBusyTime = 0;
};
Optional<BasicLoadBalancedReply> getBasicLoadBalancedReply(const BasicLoadBalancedReply* reply);
Optional<BasicLoadBalancedReply> getBasicLoadBalancedReply(const void*);

Future<Void> allAlternativesFailedDelay(Future<Void> okFuture);

struct CrustaceanAppraisal {
	double penalty;
	int64_t load;
	CrustaceanOutcome trouble;
	int32_t isLost, isBalanced, isMeasured;
};
struct CrustaceanBallot {
	int32_t errors, forPrimary, forTwin, forNeither;
};
enum class CrustaceanSide : int32_t { Primary, Twin };

class CrustaceanBalancedAnswer {
public:
	virtual ~CrustaceanBalancedAnswer() {}
	virtual CrustaceanAppraisal appraisal() const = 0;
};

template <class Reply>
class CrustaceanBalancedReply final : public CrustaceanBalancedAnswer {
public:
	explicit CrustaceanBalancedReply(const ErrorOr<Reply>& reply) : reply(reply) {}

	CrustaceanAppraisal appraisal() const override {
		const CrustaceanOutcome calm{ 0, CrustaceanState::Ready, 0, 0 };
		if (reply.isError()) {
			return { 0, 0, failed(reply.getError()), 1, 0, 0 };
		}
		const auto balanced = getLoadBalancedReply(&reply.get());
		const auto measured = getBasicLoadBalancedReply(&reply.get());
		const bool isRefused = balanced.present() && balanced.get().error.present();
		return { balanced.present() ? balanced.get().penalty : 0,
			     measured.present() ? measured.get().processBusyTime : 0,
			     isRefused ? failed(balanced.get().error.get()) : calm,
			     0,
			     balanced.present(),
			     measured.present() };
	}

	const ErrorOr<Reply> reply;
};

template <class Reply>
uint64_t encode(const ErrorOr<Reply>& reply) {
	return reinterpret_cast<uint64_t>(static_cast<CrustaceanBalancedAnswer*>(new CrustaceanBalancedReply<Reply>(reply)));
}

template <class Reply>
struct CrustaceanBalancedDecoder {
	static Reply decode(uint64_t value) {
		std::unique_ptr<CrustaceanBalancedReply<Reply>> answer(
		    static_cast<CrustaceanBalancedReply<Reply>*>(reinterpret_cast<CrustaceanBalancedAnswer*>(value)));
		return answer->reply.get();
	}
};

class CrustaceanBalancedPending {
public:
	virtual ~CrustaceanBalancedPending() {}
	virtual CrustaceanOperation* answer() const = 0;
};

template <class Reply>
class CrustaceanBalancedPendingReply final : public CrustaceanBalancedPending {
public:
	explicit CrustaceanBalancedPendingReply(Future<ErrorOr<Reply>> reply) : reply(reply) {}
	CrustaceanOperation* answer() const override { return toOperation(reply); }

	const Future<ErrorOr<Reply>> reply;
};

class CrustaceanBalancedExamination {
public:
	explicit CrustaceanBalancedExamination(const TSSEndpointData& twin) : twin(twin) {}
	virtual ~CrustaceanBalancedExamination() {}
	virtual CrustaceanOperation* hear(CrustaceanSide) const = 0;
	virtual void recordLatency(double primary, double twin) const = 0;
	virtual bool agree(const CrustaceanBalancedAnswer*, const CrustaceanBalancedAnswer*) const = 0;
	virtual int teamSize() const = 0;
	virtual std::vector<CrustaceanOperation*> askOthers() = 0;
	virtual const char* mismatchName() const = 0;
	virtual void traceMismatch(const CrustaceanBalancedAnswer*, const CrustaceanBalancedAnswer*) = 0;

	void noteMismatch();
	void noteBallot(const CrustaceanBallot&);
	void reportMismatch(const CrustaceanBalancedAnswer*, const CrustaceanBalancedAnswer*);

	const TSSEndpointData twin;

protected:
	std::unique_ptr<TraceEvent> mismatch;
};

template <class Interface, class Request, class Multi, bool P>
class CrustaceanBalancedComparison final : public CrustaceanBalancedExamination {
public:
	using Reply = REPLY_TYPE(Request);
	using Answer = CrustaceanBalancedReply<Reply>;

	CrustaceanBalancedComparison(const Request& request,
	                             Future<ErrorOr<Reply>> primary,
	                             Future<ErrorOr<Reply>> twinReply,
	                             const TSSEndpointData& twin,
	                             uint64_t token,
	                             Reference<MultiInterface<Multi>> team,
	                             RequestStream<Request, P> Interface::*channel)
	  : CrustaceanBalancedExamination(twin), request(request), primary(primary), twinReply(twinReply), token(token),
	    team(team), channel(channel) {}

	CrustaceanOperation* hear(CrustaceanSide side) const override {
		return toOperation(side == CrustaceanSide::Primary ? primary : twinReply);
	}
	void recordLatency(double primarySeconds, double twinSeconds) const override {
		twin.metrics->recordLatency(request, primarySeconds, twinSeconds);
	}
	bool agree(const CrustaceanBalancedAnswer* first, const CrustaceanBalancedAnswer* second) const override {
		return TSS_doCompare(replyOf(first), replyOf(second));
	}
	int teamSize() const override { return team->size(); }
	std::vector<CrustaceanOperation*> askOthers() override {
		std::vector<CrustaceanOperation*> asked;
		for (int member = 0; member < team->size(); member++) {
			const RequestStream<Request, P>& stream = team->get(member, channel);
			if (stream.getEndpoint().token.first() != token) {
				resetReply(request);
				asked.push_back(toOperation(stream.tryGetReply(request)));
			}
		}
		return asked;
	}
	const char* mismatchName() const override { return TSS_mismatchTraceName(request); }
	void traceMismatch(const CrustaceanBalancedAnswer* first, const CrustaceanBalancedAnswer* second) override {
		TSS_traceMismatch(*mismatch, request, replyOf(first), replyOf(second));
	}

private:
	static const Reply& replyOf(const CrustaceanBalancedAnswer* answer) {
		return static_cast<const Answer*>(answer)->reply.get();
	}

	Request request;
	const Future<ErrorOr<Reply>> primary, twinReply;
	const uint64_t token;
	const Reference<MultiInterface<Multi>> team;
	RequestStream<Request, P> Interface::*const channel;
};

class CrustaceanBalancedPanel {
public:
	virtual ~CrustaceanBalancedPanel() {}
	virtual int size() const = 0;
	virtual int nearby() const { return size(); }
	virtual int distance(int) const { return LBDistance::DISTANT; }
	virtual bool isAlwaysFresh() const { return true; }
	virtual std::string describe() const { return ""; }
	virtual const Endpoint& endpoint(int member) const = 0;
	virtual CrustaceanBalancedPending* ask(int member) = 0;
	virtual void renew() = 0;
	virtual CrustaceanBalancedExamination* examine(const TSSEndpointData&,
	                                               const CrustaceanBalancedPending*,
	                                               uint64_t token) {
		throw internal_error();
	}
};

template <class Interface, class Request, class Multi, bool P>
class CrustaceanBalancedTeam final : public CrustaceanBalancedPanel {
public:
	using Reply = REPLY_TYPE(Request);
	using Pending = CrustaceanBalancedPendingReply<Reply>;

	CrustaceanBalancedTeam(Reference<MultiInterface<Multi>> team,
	                       RequestStream<Request, P> Interface::*channel,
	                       const Request& request,
	                       TaskPriority priority)
	  : team(team), channel(channel), request(request), priority(priority) {}

	int size() const override { return team->size(); }
	int nearby() const override { return team->countBest(); }
	int distance(int member) const override { return team->getDistance(member); }
	bool isAlwaysFresh() const override { return team->alwaysFresh(); }
	std::string describe() const override { return team->description(); }
	const Endpoint& endpoint(int member) const override { return team->get(member, channel).getEndpoint(); }
	CrustaceanBalancedPending* ask(int member) override {
		return new Pending(team->get(member, channel).tryGetReply(request));
	}
	void renew() override { resetReply(request, priority); }
	CrustaceanBalancedExamination* examine(const TSSEndpointData& twin,
	                                       const CrustaceanBalancedPending* primary,
	                                       uint64_t token) override {
		resetReply(request);
		const RequestStream<Request, P> stream(twin.endpoint);
		const Future<ErrorOr<Reply>> twinReply = stream.tryGetReply(request);
		return new CrustaceanBalancedComparison<Interface, Request, Multi, P>(
		    request, static_cast<const Pending*>(primary)->reply, twinReply, twin, token, team, channel);
	}

private:
	const Reference<MultiInterface<Multi>> team;
	RequestStream<Request, P> Interface::*const channel;
	Request request;
	const TaskPriority priority;
};

template <class Interface, class Request, class Multi, bool P>
class CrustaceanBalancedProxies final : public CrustaceanBalancedPanel {
public:
	using Reply = REPLY_TYPE(Request);

	CrustaceanBalancedProxies(Reference<ModelInterface<Multi>> proxies,
	                          RequestStream<Request, P> Interface::*channel,
	                          const Request& request,
	                          TaskPriority priority,
	                          int* chosen)
	  : proxies(proxies), channel(channel), request(request), priority(priority), chosen(chosen) {}

	int size() const override { return proxies->size(); }
	const Endpoint& endpoint(int member) const override { return proxies->get(member, channel).getEndpoint(); }
	CrustaceanBalancedPending* ask(int member) override {
		if (chosen) {
			*chosen = member;
		}
		return new CrustaceanBalancedPendingReply<Reply>(proxies->get(member, channel).tryGetReply(request));
	}
	void renew() override { resetReply(request, priority); }

private:
	const Reference<ModelInterface<Multi>> proxies;
	RequestStream<Request, P> Interface::*const channel;
	Request request;
	const TaskPriority priority;
	int* const chosen;
};

extern "C" {
uint64_t crustacean_balance(CrustaceanBalancedPanel*, const CrustaceanQueueModel*, int32_t atMostOnce, CrustaceanCompletion);
uint64_t crustacean_ask_any(CrustaceanBalancedPanel*, const CrustaceanShares*, int32_t atMostOnce, CrustaceanCompletion);
}

template <class Interface, class Request, class Multi, bool P>
Future<REPLY_TYPE(Request)> loadBalance(Reference<MultiInterface<Multi>> alternatives,
                                        RequestStream<Request, P> Interface::*channel,
                                        Request request = Request(),
                                        TaskPriority taskID = TaskPriority::DefaultPromiseEndpoint,
                                        AtMostOnce atMostOnce = AtMostOnce::False,
                                        QueueModel* model = nullptr) {
	using Reply = REPLY_TYPE(Request);
	setReplyPriority(request, taskID);
	if (!alternatives) {
		return Never();
	}
	ASSERT(alternatives->size());
	return CrustaceanActor<Reply, CrustaceanBalancedDecoder<Reply>>::run([&](CrustaceanCompletion completion) {
		auto team = new CrustaceanBalancedTeam<Interface, Request, Multi, P>(alternatives, channel, request, taskID);
		return crustacean_balance(team, model ? model->rust() : nullptr, atMostOnce, completion);
	});
}

template <class Interface, class Request, class Multi, bool P>
Future<REPLY_TYPE(Request)> basicLoadBalance(Reference<ModelInterface<Multi>> alternatives,
                                             RequestStream<Request, P> Interface::*channel,
                                             Request request = Request(),
                                             TaskPriority taskID = TaskPriority::DefaultPromiseEndpoint,
                                             AtMostOnce atMostOnce = AtMostOnce::False,
                                             int* alternativeChosen = nullptr) {
	using Reply = REPLY_TYPE(Request);
	ASSERT(alternativeChosen == nullptr || atMostOnce == AtMostOnce::True);
	setReplyPriority(request, taskID);
	if (!alternatives) {
		return Never();
	}
	ASSERT(alternatives->size() && alternatives->alwaysFresh());
	return CrustaceanActor<Reply, CrustaceanBalancedDecoder<Reply>>::run([&](CrustaceanCompletion completion) {
		auto proxies = new CrustaceanBalancedProxies<Interface, Request, Multi, P>(
		    alternatives, channel, request, taskID, alternativeChosen);
		return crustacean_ask_any(proxies, alternatives->rust(), atMostOnce, completion);
	});
}
