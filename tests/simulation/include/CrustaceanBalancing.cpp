#include "CrustaceanFailure.h"
#include "CrustaceanBalancing.h"
#include "fdbrpc/MultiInterface.h"
#include "fdbrpc/simulator.h"

struct CrustaceanBalancingRules {
	double firstBackoff, longestBackoff, backoffGrowth;
	double instantSecondFactor, secondRequestBase, factorGrowth, factorDecay, budgetGrowth, largestBudget;
	double outageReset, outageSkip, shortestOutage, outageRatio, longestOutage, slowOutageRatio, longestSlowOutage;
	double firstFutureBackoff, longestFutureBackoff, futureBackoffGrowth, smoothing, twinTimeout;
	double sharesInterval, largestShareChange, largestShare, leastRequests, leastLoad;
	int64_t loadPrecision, mostStragglers, mostBadMembers;
	int32_t distrustsPenalties, verifiesTwins;
};
struct CrustaceanBalancedEndpoint {
	CrustaceanAddress address;
	uint64_t token[2];
};
struct CrustaceanOutageTimes {
	double began, latest, skipped;
};
static_assert(offsetof(NetworkInfo, newestAlternativesFailure) ==
              offsetof(NetworkInfo, oldestAlternativesFailure) + offsetof(CrustaceanOutageTimes, latest));
static_assert(offsetof(NetworkInfo, lastAlternativesFailureSkipDelay) ==
              offsetof(NetworkInfo, oldestAlternativesFailure) + offsetof(CrustaceanOutageTimes, skipped));

extern "C" {
CrustaceanQueueModel* crustacean_queue_model_open();
void crustacean_queue_model_close(CrustaceanQueueModel*);
void crustacean_queue_model_pair(const CrustaceanQueueModel*, uint64_t token, TSSEndpointData*);
void crustacean_queue_model_unpair(const CrustaceanQueueModel*, uint64_t token);
const TSSEndpointData* crustacean_queue_model_twin(const CrustaceanQueueModel*, uint64_t token);
uint64_t crustacean_queue_model_finish_later(const CrustaceanQueueModel*, CrustaceanOperation*);
CrustaceanShares* crustacean_shares_open(size_t count, int32_t balancesRequests);
void crustacean_shares_close(CrustaceanShares*);
uint64_t crustacean_outage_endure(CrustaceanOperation* recovered, CrustaceanCompletion);

void crustacean_balancing_rules(CrustaceanBalancingRules* rules) {
	*rules = { FLOW_KNOBS->LOAD_BALANCE_START_BACKOFF,
		       FLOW_KNOBS->LOAD_BALANCE_MAX_BACKOFF,
		       FLOW_KNOBS->LOAD_BALANCE_BACKOFF_RATE,
		       FLOW_KNOBS->INSTANT_SECOND_REQUEST_MULTIPLIER,
		       FLOW_KNOBS->BASE_SECOND_REQUEST_TIME,
		       FLOW_KNOBS->SECOND_REQUEST_MULTIPLIER_GROWTH,
		       FLOW_KNOBS->SECOND_REQUEST_MULTIPLIER_DECAY,
		       FLOW_KNOBS->SECOND_REQUEST_BUDGET_GROWTH,
		       FLOW_KNOBS->SECOND_REQUEST_MAX_BUDGET,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_RESET_TIME,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_SKIP_DELAY,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_MIN_DELAY,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_DELAY_RATIO,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_MAX_DELAY,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_SLOW_DELAY_RATIO,
		       FLOW_KNOBS->ALTERNATIVES_FAILURE_SLOW_MAX_DELAY,
		       FLOW_KNOBS->FUTURE_VERSION_INITIAL_BACKOFF,
		       FLOW_KNOBS->FUTURE_VERSION_MAX_BACKOFF,
		       FLOW_KNOBS->FUTURE_VERSION_BACKOFF_GROWTH,
		       FLOW_KNOBS->QUEUE_MODEL_SMOOTHING_AMOUNT,
		       FLOW_KNOBS->LOAD_BALANCE_TSS_TIMEOUT,
		       FLOW_KNOBS->BASIC_LOAD_BALANCE_UPDATE_RATE,
		       FLOW_KNOBS->BASIC_LOAD_BALANCE_MAX_CHANGE,
		       FLOW_KNOBS->BASIC_LOAD_BALANCE_MAX_PROB,
		       FLOW_KNOBS->BASIC_LOAD_BALANCE_MIN_REQUESTS,
		       FLOW_KNOBS->BASIC_LOAD_BALANCE_MIN_CPU,
		       FLOW_KNOBS->BASIC_LOAD_BALANCE_COMPUTE_PRECISION,
		       FLOW_KNOBS->MAX_LAGGING_REQUESTS_OUTSTANDING,
		       FLOW_KNOBS->LOAD_BALANCE_MAX_BAD_OPTIONS,
		       FLOW_KNOBS->LOAD_BALANCE_PENALTY_IS_BAD,
		       FLOW_KNOBS->LOAD_BALANCE_TSS_MISMATCH_VERIFY_SS };
}
double* crustacean_outage_times() {
	return &g_network->networkInfo.oldestAlternativesFailure;
}
void crustacean_twin_drop(TSSEndpointData* twin) {
	delete twin;
}

void crustacean_panel_drop(CrustaceanBalancedPanel* panel) {
	delete panel;
}
int32_t crustacean_panel_size(CrustaceanBalancedPanel* panel) {
	return panel->size();
}
int32_t crustacean_panel_nearby(CrustaceanBalancedPanel* panel) {
	return panel->nearby();
}
int32_t crustacean_panel_distance(CrustaceanBalancedPanel* panel, int32_t member) {
	return panel->distance(member);
}
int32_t crustacean_panel_is_fresh(CrustaceanBalancedPanel* panel) {
	return panel->isAlwaysFresh();
}
void crustacean_panel_describe(CrustaceanBalancedPanel* panel, CrustaceanCollector<CrustaceanKey> text) {
	const std::string description = panel->describe();
	text(toCrustacean(StringRef(description)));
}
CrustaceanBalancedEndpoint crustacean_panel_endpoint(CrustaceanBalancedPanel* panel, int32_t member) {
	const Endpoint& endpoint = panel->endpoint(member);
	return { toCrustacean(endpoint.getPrimaryAddress()), { endpoint.token.first(), endpoint.token.second() } };
}
int32_t crustacean_panel_has_failed(CrustaceanBalancedPanel* panel, int32_t member) {
	return IFailureMonitor::failureMonitor().getState(panel->endpoint(member)).isFailed();
}
CrustaceanOperation* crustacean_panel_returns(CrustaceanBalancedPanel* panel, int32_t member) {
	return toOperation(IFailureMonitor::failureMonitor().onStateEqual(panel->endpoint(member), FailureStatus(false)));
}
CrustaceanBalancedPending* crustacean_panel_ask(CrustaceanBalancedPanel* panel, int32_t member) {
	return panel->ask(member);
}
void crustacean_panel_renew(CrustaceanBalancedPanel* panel) {
	panel->renew();
}
CrustaceanBalancedExamination* crustacean_panel_examine(CrustaceanBalancedPanel* panel,
                                                        const TSSEndpointData* twin,
                                                        const CrustaceanBalancedPending* primary,
                                                        uint64_t token) {
	return panel->examine(*twin, primary, token);
}

void crustacean_pending_drop(CrustaceanBalancedPending* pending) {
	delete pending;
}
CrustaceanOperation* crustacean_pending_answer(const CrustaceanBalancedPending* pending) {
	return pending->answer();
}
void crustacean_balanced_answer_drop(CrustaceanBalancedAnswer* answer) {
	delete answer;
}
CrustaceanAppraisal crustacean_balanced_answer_appraisal(const CrustaceanBalancedAnswer* answer) {
	return answer->appraisal();
}

void crustacean_examination_drop(CrustaceanBalancedExamination* examination) {
	delete examination;
}
CrustaceanOperation* crustacean_examination_hear(CrustaceanBalancedExamination* examination, CrustaceanSide side) {
	return examination->hear(side);
}
uint64_t crustacean_examination_twin(CrustaceanBalancedExamination* examination) {
	return examination->twin.tssId.first();
}
void crustacean_examination_count(CrustaceanBalancedExamination* examination, int32_t isTimeout) {
	TSSMetrics& metrics = *examination->twin.metrics;
	++(isTimeout ? metrics.tssTimeouts : metrics.requests);
}
void crustacean_examination_blame(CrustaceanBalancedExamination* examination, CrustaceanSide side, int32_t code) {
	TSSMetrics& metrics = *examination->twin.metrics;
	side == CrustaceanSide::Primary ? metrics.ssError(code) : metrics.tssError(code);
}
void crustacean_examination_record(CrustaceanBalancedExamination* examination, double primary, double twin) {
	examination->recordLatency(primary, twin);
}
int32_t crustacean_examination_agree(CrustaceanBalancedExamination* examination,
                                     const CrustaceanBalancedAnswer* first,
                                     const CrustaceanBalancedAnswer* second) {
	return examination->agree(first, second);
}
int32_t crustacean_examination_team_size(CrustaceanBalancedExamination* examination) {
	return examination->teamSize();
}
void crustacean_examination_ask_others(CrustaceanBalancedExamination* examination,
                                       CrustaceanCollector<CrustaceanOperation*> asked) {
	for (CrustaceanOperation* operation : examination->askOthers()) {
		asked(operation);
	}
}
void crustacean_examination_note_mismatch(CrustaceanBalancedExamination* examination) {
	examination->noteMismatch();
}
void crustacean_examination_note_ballot(CrustaceanBalancedExamination* examination, CrustaceanBallot ballot) {
	examination->noteBallot(ballot);
}
void crustacean_examination_report(CrustaceanBalancedExamination* examination,
                                   const CrustaceanBalancedAnswer* primary,
                                   const CrustaceanBalancedAnswer* twin) {
	examination->reportMismatch(primary, twin);
}
}

namespace {

Severity mismatchSeverity() {
	return g_network->isSimulated() && g_simulator->tssMode == ISimulator::TSSMode::EnabledDropMutations
	           ? SevWarnAlways
	           : SevError;
}

} // namespace

void CrustaceanBalancedExamination::noteMismatch() {
	CODE_PROBE(true, "TSS Mismatch");
	mismatch = std::make_unique<TraceEvent>(mismatchSeverity(), mismatchName());
	mismatch->setMaxEventLength(FLOW_KNOBS->TSS_LARGE_TRACE_SIZE);
	mismatch->detail("TSSID", twin.tssId);
}
void CrustaceanBalancedExamination::noteBallot(const CrustaceanBallot& ballot) {
	CODE_PROBE(true, "checking TSS mismatch against rest of storage team");
	mismatch->detail("TeamCheckErrors", ballot.errors)
	    .detail("TeamCheckMatchSS", ballot.forPrimary)
	    .detail("TeamCheckMatchTSS", ballot.forTwin)
	    .detail("TeamCheckMatchNeither", ballot.forNeither);
}
void CrustaceanBalancedExamination::reportMismatch(const CrustaceanBalancedAnswer* primary,
                                                   const CrustaceanBalancedAnswer* answer) {
	if (!twin.metrics->shouldRecordDetailedMismatch()) {
		mismatch->disable();
		return;
	}
	traceMismatch(primary, answer);
	CODE_PROBE(FLOW_KNOBS->LOAD_BALANCE_TSS_MISMATCH_TRACE_FULL, "Tracing Full TSS Mismatch");
	CODE_PROBE(!FLOW_KNOBS->LOAD_BALANCE_TSS_MISMATCH_TRACE_FULL,
	           "Tracing Partial TSS Mismatch and storing the rest in FDB");
	if (!FLOW_KNOBS->LOAD_BALANCE_TSS_MISMATCH_TRACE_FULL) {
		mismatch->disable();
		const UID id = deterministicRandom()->randomUniqueID();
		twin.metrics->recordDetailedMismatchData(id, mismatch->getFields().toString());
		TraceEvent(mismatchSeverity(), mismatchName()).detail("TSSID", twin.tssId).detail("MismatchId", id);
	}
}

QueueModel::QueueModel() : model(crustacean_queue_model_open()) {}
QueueModel::~QueueModel() {
	crustacean_queue_model_close(model);
}
void QueueModel::updateTssEndpoint(uint64_t endpointId, const TSSEndpointData& twin) {
	crustacean_queue_model_pair(model, endpointId, new TSSEndpointData(twin));
}
void QueueModel::removeTssEndpoint(uint64_t endpointId) {
	crustacean_queue_model_unpair(model, endpointId);
}
Optional<TSSEndpointData> QueueModel::getTssData(uint64_t endpointId) const {
	const TSSEndpointData* twin = crustacean_queue_model_twin(model, endpointId);
	return twin ? Optional<TSSEndpointData>(*twin) : Optional<TSSEndpointData>();
}
void QueueModel::finishLater(Future<Void> work) {
	crustacean_queue_model_finish_later(model, toOperation(work));
}

CrustaceanShares* crustaceanOpenShares(size_t count, bool balancesRequests) {
	return crustacean_shares_open(count, balancesRequests);
}
void crustaceanCloseShares(CrustaceanShares* shares) {
	crustacean_shares_close(shares);
}

Future<Void> allAlternativesFailedDelay(Future<Void> okFuture) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_outage_endure(toOperation(okFuture), completion);
	});
}

Optional<LoadBalancedReply> getLoadBalancedReply(const LoadBalancedReply* reply) {
	return *reply;
}
Optional<LoadBalancedReply> getLoadBalancedReply(const void*) {
	return Optional<LoadBalancedReply>();
}
Optional<BasicLoadBalancedReply> getBasicLoadBalancedReply(const BasicLoadBalancedReply* reply) {
	return *reply;
}
Optional<BasicLoadBalancedReply> getBasicLoadBalancedReply(const void*) {
	return Optional<BasicLoadBalancedReply>();
}
