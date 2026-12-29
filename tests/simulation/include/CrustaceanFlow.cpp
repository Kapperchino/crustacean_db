#include "CrustaceanFlow.h"
#include "flow/IAsyncFile.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

uint64_t encode(const Reference<IAsyncFile>& file) {
	return reinterpret_cast<uint64_t>(Reference<IAsyncFile>(file).extractPtr());
}

namespace {

struct Loan : ReferenceCounted<Loan>, NonCopyable {
	explicit Loan(void* lender) : lender(lender) {}
	~Loan() { crustacean_loan_return(lender); }
	void* lender;
};

std::string toString(CrustaceanKey bytes) {
	return std::string(reinterpret_cast<const char*>(bytes.first), bytes.count);
}

bool misbehaves(const std::string& file, int line, double probability) {
	double chance = probability > 0 ? probability : P_BUGGIFIED_SECTION_FIRES[int(BuggifyType::General)];
	return getSBVar(file, line, BuggifyType::General) && deterministicRandom()->random01() < chance;
}

using TakeInTurn = Future<Void> (*)(FlowLock* const&, TaskPriority const&, int64_t const&);
TakeInTurn takeInTurn();

template <TakeInTurn function>
struct Opened {
	friend TakeInTurn takeInTurn() { return function; }
};
template struct Opened<&FlowLock::takeActor>;

const int64_t DIRECT = IAsyncFile::OPEN_READWRITE | IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_UNBUFFERED |
                       IAsyncFile::OPEN_LOCK;
const int64_t ATOMIC = DIRECT | IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_CREATE;

} // namespace

CrustaceanOperation* crustaceanOpened(Future<Reference<IAsyncFile>> file) {
	return awaited(file);
}

enum class CrustaceanValue : int32_t { Number, Real, Text };

struct CrustaceanDetail {
	const char* name;
	CrustaceanValue kind;
	const uint8_t* text;
	size_t length;
	int64_t number;
	double real;
};

static void addDetail(BaseTraceEvent& trace, const CrustaceanDetail& detail) {
	switch (detail.kind) {
	case CrustaceanValue::Number:
		trace.detail(detail.name, detail.number);
		break;
	case CrustaceanValue::Real:
		trace.detail(detail.name, detail.real);
		break;
	case CrustaceanValue::Text:
		trace.detail(detail.name, std::string(reinterpret_cast<const char*>(detail.text), detail.length));
		break;
	}
}

extern "C" {

CrustaceanOutcome crustacean_operation_outcome(CrustaceanOperation* operation) {
	return operation->outcome();
}
void crustacean_operation_listen(CrustaceanOperation* operation, CrustaceanWaker* waker) {
	operation->listen(waker);
}
void crustacean_operation_rest(CrustaceanOperation* operation) {
	operation->rest();
}
void crustacean_operation_drop(CrustaceanOperation* operation) {
	delete operation;
}

CrustaceanOutcome crustacean_attempt(void (*work)(void*), void* context) {
	try {
		work(context);
		return { 0, CrustaceanState::Ready, 0, 0 };
	} catch (Error& error) {
		return { 0, CrustaceanState::Failed, uint16_t(error.code()), uint16_t(error.isInjectedFault()) };
	} catch (std::exception&) {
		return { 0, CrustaceanState::Failed, error_code_unknown_error, 0 };
	}
}
void crustacean_note_failure(CrustaceanKey explanation, CrustaceanKey file, uint32_t line) {
	internal_error_impl(toRef(explanation).toString().c_str(), toRef(file).toString().c_str(), line);
}
[[noreturn]] void crustacean_raise(CrustaceanOutcome outcome) {
	throw toError(outcome);
}

CrustaceanKey crustacean_text_view(const Standalone<StringRef>* text) {
	return toCrustacean(*text);
}
void crustacean_text_drop(Standalone<StringRef>* text) {
	delete text;
}

double crustacean_now() {
	return now();
}
double crustacean_timer() {
	return g_network->timer();
}
int32_t crustacean_priority() {
	return int32_t(g_network->getCurrentTask());
}
void crustacean_set_priority(int32_t priority) {
	g_network->setCurrentTask(TaskPriority(priority));
}
CrustaceanOperation* crustacean_pause(double seconds, int32_t priority) {
	return awaited(delay(seconds, TaskPriority(priority)));
}
CrustaceanOperation* crustacean_pause_about(double seconds, int32_t priority) {
	return awaited(delayJittered(seconds, TaskPriority(priority)));
}
CrustaceanOperation* crustacean_hand_over(int32_t priority) {
	Reference<FlowLock> lock = makeReference<FlowLock>();
	Future<Void> handed = takeInTurn()(lock.getPtr(), TaskPriority(priority), 1);
	lock->release(0);
	return awaited(holdWhile(lock, handed));
}
CrustaceanOperation* crustacean_give_way(int32_t priority) {
	Future<Void> turn = yield(TaskPriority(priority));
	return turn.isReady() && !turn.isError() ? nullptr : awaited(turn);
}
CrustaceanOperation* crustacean_breathe() {
	TaskPriority task = g_network->getCurrentTask();
	return g_network->check_yield(task) ? awaited(delay(0, task)) : nullptr;
}
int32_t crustacean_pressed(int32_t priority) {
	return check_yield(TaskPriority(priority));
}

CrustaceanOperation* crustacean_file_open(CrustaceanKey path, int32_t atomic) {
	return awaited(
	    IAsyncFileSystem::filesystem()->open(toString(path), atomic ? ATOMIC : DIRECT, atomic ? 0600 : 0));
}
CrustaceanOperation* crustacean_file_remove(CrustaceanKey path, int32_t durable) {
	return awaited(IAsyncFileSystem::filesystem()->incrementalDeleteFile(toString(path), durable));
}
void crustacean_file_retain(IAsyncFile* file) {
	file->addref();
}
void crustacean_file_release(IAsyncFile* file) {
	file->delref();
}
CrustaceanOperation* crustacean_file_size(IAsyncFile* file) {
	return awaited(file->size());
}
CrustaceanOperation* crustacean_file_read(IAsyncFile* file, uint8_t* data, int32_t length, int64_t offset, void* lender) {
	return awaited(uncancellable(holdWhile(makeReference<Loan>(lender), file->read(data, length, offset))));
}
CrustaceanOperation* crustacean_file_read_while_wanted(IAsyncFile* file,
                                                       uint8_t* data,
                                                       int32_t length,
                                                       int64_t offset,
                                                       void* lender) {
	Future<int> reading = holdWhile(makeReference<Loan>(lender), file->read(data, length, offset));
	return awaited(g_network->isSimulated() ? reading : uncancellable(reading));
}
CrustaceanOperation* crustacean_file_write(IAsyncFile* file,
                                           const uint8_t* data,
                                           int32_t length,
                                           int64_t offset,
                                           void* lender) {
	return awaited(uncancellable(holdWhile(makeReference<Loan>(lender), file->write(data, length, offset))));
}
CrustaceanOperation* crustacean_file_zero(IAsyncFile* file, int64_t offset, int64_t length) {
	return awaited(file->zeroRange(offset, length));
}
CrustaceanOperation* crustacean_file_truncate(IAsyncFile* file, int64_t size) {
	return awaited(file->truncate(size));
}
CrustaceanOperation* crustacean_file_sync(IAsyncFile* file) {
	return awaited(file->sync());
}

int32_t crustacean_misbehaves(CrustaceanKey component, uint32_t number, double probability) {
	return misbehaves(toString(component), number, probability);
}
double crustacean_uniform() {
	return deterministicRandom()->random01();
}
int64_t crustacean_between(int64_t first, int64_t end) {
	return deterministicRandom()->randomInt(first, end);
}
int64_t crustacean_skewed(int64_t first, int64_t end) {
	return deterministicRandom()->randomSkewedUInt32(first, end);
}
int32_t crustacean_scrutinizes() {
	return EXPENSIVE_VALIDATION;
}
int32_t crustacean_simulated() {
	return g_network->isSimulated();
}

int32_t crustacean_report(const CrustaceanEvent* event) {
	TraceEvent trace(Severity(event->severity), event->kind, UID(event->id[0], event->id[1]));
	crustacean_describe(&trace, event);
	return trace.isEnabled();
}
void crustacean_describe(TraceEvent* described, const CrustaceanEvent* event) {
	TraceEvent& trace = *described;
	if (event->longest) {
		trace.setMaxEventLength(event->longest);
	}
	if (event->longestDetail) {
		trace.setMaxFieldLength(event->longestDetail);
	}
	for (size_t i = 0; i < event->preceding; i++) {
		addDetail(trace, event->details[i]);
	}
	if (event->fault.state == CrustaceanState::Failed) {
		trace.errorUnsuppressed(toError(event->fault));
	}
	if (event->quietSeconds > 0) {
		trace.suppressFor(event->quietSeconds);
	}
	for (size_t i = event->preceding; i < event->count; i++) {
		addDetail(trace, event->details[i]);
	}
	if (event->topic.count) {
		trace.trackLatest(toString(event->topic));
	}
}

int32_t crustacean_notices(int32_t severity) {
	return severity >= FLOW_KNOBS->MIN_TRACE_SEVERITY;
}

TraceEvent* crustacean_note_open(const char* kind, uint64_t first, uint64_t second, double quiet) {
	auto note = new TraceEvent(kind, UID(first, second));
	if (quiet > 0) {
		note->suppressFor(quiet);
	}
	return note;
}
void crustacean_note_add(TraceEvent* note, const CrustaceanDetail* detail) {
	addDetail(*note, *detail);
}
void crustacean_note_close(TraceEvent* note) {
	delete note;
}

void crustacean_request_drop(CrustaceanAsked* request) {
	delete request;
}
void crustacean_future_release(Future<Void>* future) {
	delete future;
}
void crustacean_promise_settle(Promise<Void>* promise, CrustaceanOutcome outcome) {
	switch (outcome.state) {
	case CrustaceanState::Failed:
		promise->sendError(toError(outcome));
		break;
	case CrustaceanState::Ready:
		promise->send(Void());
		break;
	case CrustaceanState::Pending:
	case CrustaceanState::Never:
		promise->send(Never());
		break;
	}
	delete promise;
}
}
