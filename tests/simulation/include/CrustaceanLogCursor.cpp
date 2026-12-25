#include "CrustaceanLogCursor.h"
#include "CrustaceanFlow.h"
#include "fdbrpc/FailureMonitor.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbrpc/ReplicationUtils.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"
#include <map>
#include "flow/actorcompiler.h"

using CrustaceanLog = AsyncVar<OptionalInterface<TLogInterface>>;
using CrustaceanPeekStream = ReplyPromiseStream<TLogPeekStreamReply>;

template <class T>
struct CrustaceanReaderItems {
	const T* first;
	size_t count;
};
struct CrustaceanPage : ReferenceCounted<CrustaceanPage>, NonCopyable {
	TLogPeekReply reply;
};
struct CrustaceanCursorSettings {
	double trackerExpiration, resetInterval, longestLatency, statsInterval, slowReplies, slowRatio, gatheringDelay;
	int32_t parallelRequests, fullReplyBytes, outstandingMessages, prefetchedEpochs, streaming, countSmallReplies;
};
struct CrustaceanStretch {
	int64_t begin, end;
	CrustaceanReaderTag tag;
	int32_t answerWhenEmpty, parallel;
};
struct CrustaceanTeam {
	CrustaceanReaderItems<CrustaceanLog*> servers;
	LogSet* policy;
	int32_t readQuorum, replication;
};
struct CrustaceanReaderFleet {
	CrustaceanReaderItems<CrustaceanTeam> teams;
	int32_t home, favourite, layered;
};
struct CrustaceanLogVersion {
	int64_t version;
	uint32_t sub;
	int32_t hasMessage;
};
struct CrustaceanIntake {
	int64_t begin, end;
	int32_t split, discardPopped;
};
struct CrustaceanReaderMessage {
	CrustaceanPage* page;
	size_t start, header, length;
};
struct CrustaceanKnown {
	int64_t latest, committed;
};

extern "C" {
CrustaceanCursorHandle* crustacean_cursor_of_server(const CrustaceanCursorSettings*, CrustaceanLog*, CrustaceanStretch);
CrustaceanCursorHandle* crustacean_cursor_of_replicas(const CrustaceanCursorSettings*,
                                                      const CrustaceanReaderFleet*,
                                                      CrustaceanStretch);
CrustaceanCursorHandle* crustacean_cursor_of_epochs(const CrustaceanCursorSettings*,
                                                    CrustaceanReaderItems<const CrustaceanCursorHandle*>,
                                                    CrustaceanReaderItems<CrustaceanLogVersion> ends);
CrustaceanCursorHandle* crustacean_cursor_of_servers(const CrustaceanCursorSettings*,
                                                     CrustaceanReaderItems<CrustaceanLog*>,
                                                     CrustaceanStretch);
CrustaceanCursorHandle* crustacean_cursor_of_cursors(const CrustaceanCursorSettings*,
                                                     CrustaceanReaderItems<const CrustaceanCursorHandle*>,
                                                     const CrustaceanIntake*);
CrustaceanCursorHandle* crustacean_cursor_share(const CrustaceanCursorHandle*);
CrustaceanCursorHandle* crustacean_cursor_snapshot(const CrustaceanCursorHandle*);
void crustacean_cursor_close(CrustaceanCursorHandle*);
CrustaceanLogVersion crustacean_cursor_position(const CrustaceanCursorHandle*);
CrustaceanReaderMessage crustacean_cursor_message(const CrustaceanCursorHandle*);
uint64_t crustacean_cursor_protocol(const CrustaceanCursorHandle*);
void crustacean_cursor_set_protocol(const CrustaceanCursorHandle*, uint64_t protocol);
void crustacean_cursor_advance(const CrustaceanCursorHandle*);
void crustacean_cursor_advance_to(const CrustaceanCursorHandle*, CrustaceanLogVersion target);
uint64_t crustacean_reader_more(const CrustaceanCursorHandle*, int32_t priority, CrustaceanCompletion);
uint64_t crustacean_cursor_failure(const CrustaceanCursorHandle*, CrustaceanCompletion);
int32_t crustacean_cursor_active(const CrustaceanCursorHandle*);
int32_t crustacean_cursor_exhausted(const CrustaceanCursorHandle*);
int64_t crustacean_reader_popped(const CrustaceanCursorHandle*);
CrustaceanKnown crustacean_cursor_known(const CrustaceanCursorHandle*);
int32_t crustacean_cursor_preferred_server(const CrustaceanCursorHandle*, uint64_t* identity);
int32_t crustacean_cursor_current_server(const CrustaceanCursorHandle*, uint64_t* identity);
}

namespace {

template <class T>
CrustaceanReaderItems<T> itemsOf(const std::vector<T>& values) {
	return { values.data(), values.size() };
}

void store(UID id, uint64_t* identity) {
	identity[0] = id.first();
	identity[1] = id.second();
}

Tag toTag(const CrustaceanReaderTag& tag) {
	return Tag(int8_t(tag.locality), uint16_t(tag.id));
}

template <class Request>
const Endpoint& endpointOf(const RequestStream<Request>& stream) {
	return stream.getEndpoint();
}

const Endpoint& doorOf(const CrustaceanLog* log, int32_t streams) {
	const TLogInterface& interf = log->get().interf();
	return streams ? endpointOf(interf.peekStreamMessages) : endpointOf(interf.peekMessages);
}

CrustaceanCursorSettings settings() {
	return { SERVER_KNOBS->PEEK_TRACKER_EXPIRATION_TIME, SERVER_KNOBS->PEEK_RESET_INTERVAL,
		     SERVER_KNOBS->PEEK_MAX_LATENCY,             SERVER_KNOBS->PEEK_STATS_INTERVAL,
		     SERVER_KNOBS->PEEK_STATS_SLOW_AMOUNT,       SERVER_KNOBS->PEEK_STATS_SLOW_RATIO,
		     SERVER_KNOBS->DESIRED_GET_MORE_DELAY,       SERVER_KNOBS->PARALLEL_GET_MORE_REQUESTS,
		     SERVER_KNOBS->DESIRED_TOTAL_BYTES,          SERVER_KNOBS->DESIRED_OUTSTANDING_MESSAGES,
		     SERVER_KNOBS->MULTI_CURSOR_PRE_FETCH_LIMIT, SERVER_KNOBS->PEEK_USING_STREAMING,
		     SERVER_KNOBS->PEEK_COUNT_SMALL_MESSAGES };
}

std::vector<CrustaceanLog*> logsOf(const std::vector<Reference<CrustaceanLog>>& servers) {
	std::vector<CrustaceanLog*> logs;
	for (const auto& server : servers) {
		logs.push_back(server.getPtr());
	}
	return logs;
}

struct CrustaceanReading {
	Reference<CrustaceanPage> page;
	ArenaReader reader;

	explicit CrustaceanReading(CrustaceanPage* page)
	  : page(Reference<CrustaceanPage>::addRef(page)), reader(page->reply.arena, page->reply.messages, Unversioned()) {}

	void skipTo(StringRef body) {
		const auto* position = static_cast<const uint8_t*>(reader.peekBytes(0));
		reader.readBytes(std::max<int64_t>(0, body.begin() - position));
	}
};

class CrustaceanReaderCursor final : public ILogSystem::IPeekCursor, public ReferenceCounted<CrustaceanReaderCursor> {
public:
	explicit CrustaceanReaderCursor(CrustaceanCursorHandle* handle) : handle(handle) {}
	~CrustaceanReaderCursor() { crustacean_cursor_close(handle); }

	static const CrustaceanCursorHandle* handleOf(const Reference<IPeekCursor>& cursor) {
		return static_cast<const CrustaceanReaderCursor*>(cursor->crustacean.getPtr())->handle;
	}
	static std::vector<const CrustaceanCursorHandle*> handlesOf(const std::vector<Reference<IPeekCursor>>& cursors) {
		std::vector<const CrustaceanCursorHandle*> handles;
		for (const auto& cursor : cursors) {
			handles.push_back(handleOf(cursor));
		}
		return handles;
	}

	Reference<IPeekCursor> cloneNoMore() override {
		return makeReference<CrustaceanReaderCursor>(crustacean_cursor_snapshot(handle));
	}
	void setProtocolVersion(ProtocolVersion version) override {
		crustacean_cursor_set_protocol(handle, version.versionWithFlags());
	}
	bool hasMessage() const override { return crustacean_cursor_position(handle).hasMessage; }
	VectorRef<Tag> getTags() const override {
		const size_t fixed = sizeof(int32_t) + sizeof(uint32_t) + sizeof(uint16_t);
		CrustaceanReaderMessage message = current();
		StringRef tags = part(message, fixed, message.header);
		return VectorRef<Tag>((Tag*)tags.begin(), tags.size() / sizeof(Tag));
	}
	Arena& arena() override {
		page = Reference<CrustaceanPage>::addRef(current().page);
		return page->reply.arena;
	}
	ArenaReader* reader() override {
		CrustaceanReaderMessage message = current();
		CrustaceanReading& reading = readings.try_emplace(message.page, message.page).first->second;
		reading.skipTo(part(message, message.header, message.length));
		reading.reader.setProtocolVersion(ProtocolVersion(crustacean_cursor_protocol(handle)));
		return &reading.reader;
	}
	StringRef getMessage() override {
		CrustaceanReaderMessage message = current();
		return part(message, message.header, message.length);
	}
	StringRef getMessageWithTags() override {
		CrustaceanReaderMessage message = current();
		return part(message, 0, message.length);
	}
	void nextMessage() override { crustacean_cursor_advance(handle); }
	void advanceTo(LogMessageVersion n) override { crustacean_cursor_advance_to(handle, { n.version, n.sub, 0 }); }
	Future<Void> getMore(TaskPriority taskID) override {
		readings.clear();
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_reader_more(handle, int32_t(taskID), completion);
		});
	}
	Future<Void> onFailed() const override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_cursor_failure(handle, completion); });
	}
	bool isActive() const override { return crustacean_cursor_active(handle); }
	bool isExhausted() const override { return crustacean_cursor_exhausted(handle); }
	const LogMessageVersion& version() const override {
		CrustaceanLogVersion position = crustacean_cursor_position(handle);
		reached = LogMessageVersion(position.version, position.sub);
		return reached;
	}
	Version popped() const override { return crustacean_reader_popped(handle); }
	Version getMaxKnownVersion() const override { return crustacean_cursor_known(handle).latest; }
	Version getMinKnownCommittedVersion() const override { return crustacean_cursor_known(handle).committed; }
	Optional<UID> getPrimaryPeekLocation() const override { return locate(crustacean_cursor_preferred_server); }
	Optional<UID> getCurrentPeekLocation() const override { return locate(crustacean_cursor_current_server); }

	void addref() override { ReferenceCounted<CrustaceanReaderCursor>::addref(); }
	void delref() override { ReferenceCounted<CrustaceanReaderCursor>::delref(); }

private:
	CrustaceanReaderMessage current() const { return crustacean_cursor_message(handle); }

	static StringRef part(const CrustaceanReaderMessage& message, size_t from, size_t to) {
		return message.page->reply.messages.substr(message.start + from, to - from);
	}

	Optional<UID> locate(int32_t (*find)(const CrustaceanCursorHandle*, uint64_t*)) const {
		uint64_t identity[2];
		return find(handle, identity) ? Optional<UID>(UID(identity[0], identity[1])) : Optional<UID>();
	}

	CrustaceanCursorHandle* const handle;
	Reference<CrustaceanPage> page;
	std::map<const CrustaceanPage*, CrustaceanReading> readings;
	mutable LogMessageVersion reached;
};

CrustaceanStretch stretch(Tag tag, Version begin, Version end, bool answerWhenEmpty, bool parallel) {
	return { begin, end, { tag.locality, tag.id }, answerWhenEmpty, parallel };
}

}

CrustaceanCursorHandle* shareCrustaceanCursor(const Reference<ILogSystem::IPeekCursor>& cursor) {
	return crustacean_cursor_share(CrustaceanReaderCursor::handleOf(cursor));
}

#define CRUSTACEAN_FORWARD(Cursor)                                                                                     \
	Reference<ILogSystem::IPeekCursor> ILogSystem::Cursor::cloneNoMore() {                                             \
		return crustacean->cloneNoMore();                                                                              \
	}                                                                                                                  \
	void ILogSystem::Cursor::setProtocolVersion(ProtocolVersion version) {                                             \
		crustacean->setProtocolVersion(version);                                                                       \
	}                                                                                                                  \
	Arena& ILogSystem::Cursor::arena() {                                                                               \
		return crustacean->arena();                                                                                    \
	}                                                                                                                  \
	ArenaReader* ILogSystem::Cursor::reader() {                                                                        \
		return crustacean->reader();                                                                                   \
	}                                                                                                                  \
	bool ILogSystem::Cursor::hasMessage() const {                                                                      \
		return crustacean->hasMessage();                                                                               \
	}                                                                                                                  \
	void ILogSystem::Cursor::nextMessage() {                                                                           \
		crustacean->nextMessage();                                                                                     \
	}                                                                                                                  \
	StringRef ILogSystem::Cursor::getMessage() {                                                                       \
		return crustacean->getMessage();                                                                               \
	}                                                                                                                  \
	StringRef ILogSystem::Cursor::getMessageWithTags() {                                                               \
		return crustacean->getMessageWithTags();                                                                       \
	}                                                                                                                  \
	VectorRef<Tag> ILogSystem::Cursor::getTags() const {                                                               \
		return crustacean->getTags();                                                                                  \
	}                                                                                                                  \
	void ILogSystem::Cursor::advanceTo(LogMessageVersion n) {                                                          \
		crustacean->advanceTo(n);                                                                                      \
	}                                                                                                                  \
	Future<Void> ILogSystem::Cursor::getMore(TaskPriority taskID) {                                                    \
		return crustacean->getMore(taskID);                                                                            \
	}                                                                                                                  \
	Future<Void> ILogSystem::Cursor::onFailed() const {                                                                \
		return crustacean->onFailed();                                                                                 \
	}                                                                                                                  \
	bool ILogSystem::Cursor::isActive() const {                                                                        \
		return crustacean->isActive();                                                                                 \
	}                                                                                                                  \
	bool ILogSystem::Cursor::isExhausted() const {                                                                     \
		return crustacean->isExhausted();                                                                              \
	}                                                                                                                  \
	const LogMessageVersion& ILogSystem::Cursor::version() const {                                                     \
		return crustacean->version();                                                                                  \
	}                                                                                                                  \
	Version ILogSystem::Cursor::popped() const {                                                                       \
		return crustacean->popped();                                                                                   \
	}                                                                                                                  \
	Version ILogSystem::Cursor::getMinKnownCommittedVersion() const {                                                  \
		return crustacean->getMinKnownCommittedVersion();                                                              \
	}                                                                                                                  \
	Optional<UID> ILogSystem::Cursor::getPrimaryPeekLocation() const {                                                 \
		return crustacean->getPrimaryPeekLocation();                                                                   \
	}                                                                                                                  \
	Optional<UID> ILogSystem::Cursor::getCurrentPeekLocation() const {                                                 \
		return crustacean->getCurrentPeekLocation();                                                                   \
	}

CRUSTACEAN_FORWARD(ServerPeekCursor)
CRUSTACEAN_FORWARD(MergedPeekCursor)
CRUSTACEAN_FORWARD(SetPeekCursor)
CRUSTACEAN_FORWARD(MultiCursor)
CRUSTACEAN_FORWARD(BufferedCursor)

ILogSystem::ServerPeekCursor::ServerPeekCursor(Reference<AsyncVar<OptionalInterface<TLogInterface>>> const& interf,
                                               Tag tag,
                                               Version begin,
                                               Version end,
                                               bool returnIfBlocked,
                                               bool parallelGetMore)
  : tag(tag), rd(Arena(), StringRef(), Unversioned()) {
	CrustaceanCursorSettings knobs = settings();
	crustacean = makeReference<CrustaceanReaderCursor>(crustacean_cursor_of_server(
	    &knobs, interf.getPtr(), stretch(tag, begin, end, returnIfBlocked, parallelGetMore)));
}

ILogSystem::MergedPeekCursor::MergedPeekCursor(
    std::vector<Reference<AsyncVar<OptionalInterface<TLogInterface>>>> const& logServers,
    int bestServer,
    int readQuorum,
    Tag tag,
    Version begin,
    Version end,
    bool parallelGetMore,
    std::vector<LocalityData> const& tLogLocalities,
    Reference<IReplicationPolicy> const tLogPolicy,
    int tLogReplicationFactor) {
	if (tLogPolicy) {
		logSet = makeReference<LogSet>();
		logSet->tLogPolicy = tLogPolicy;
		logSet->tLogLocalities = tLogLocalities;
		filterLocalityDataForPolicy(logSet->tLogPolicy, &logSet->tLogLocalities);
		logSet->updateLocalitySet(logSet->tLogLocalities);
	}
	std::vector<CrustaceanLog*> logs = logsOf(logServers);
	std::vector<CrustaceanTeam> teams{ { itemsOf(logs), logSet.getPtr(), readQuorum, tLogReplicationFactor } };
	CrustaceanReaderFleet fleet{ itemsOf(teams), 0, bestServer, false };
	CrustaceanCursorSettings knobs = settings();
	crustacean = makeReference<CrustaceanReaderCursor>(crustacean_cursor_of_replicas(
	    &knobs, &fleet, stretch(tag, begin, end, bestServer >= 0, parallelGetMore)));
}

ILogSystem::SetPeekCursor::SetPeekCursor(std::vector<Reference<LogSet>> const& logSets,
                                         int bestSet,
                                         int bestServer,
                                         Tag tag,
                                         Version begin,
                                         Version end,
                                         bool parallelGetMore) {
	ASSERT(bestSet >= 0);
	std::vector<std::vector<CrustaceanLog*>> logs;
	for (const auto& logSet : logSets) {
		logs.push_back(logsOf(logSet->logServers));
	}
	std::vector<CrustaceanTeam> teams;
	for (int i = 0; i < logSets.size(); i++) {
		int replication = logSets[i]->tLogReplicationFactor;
		teams.push_back({ itemsOf(logs[i]), logSets[i].getPtr(), int(logs[i].size()) + 1 - replication, replication });
	}
	CrustaceanReaderFleet fleet{ itemsOf(teams), bestSet, bestServer, true };
	CrustaceanCursorSettings knobs = settings();
	crustacean = makeReference<CrustaceanReaderCursor>(
	    crustacean_cursor_of_replicas(&knobs, &fleet, stretch(tag, begin, end, true, parallelGetMore)));
}

ILogSystem::MultiCursor::MultiCursor(std::vector<Reference<IPeekCursor>> cursors,
                                     std::vector<LogMessageVersion> epochEnds) {
	std::vector<const CrustaceanCursorHandle*> handles = CrustaceanReaderCursor::handlesOf(cursors);
	std::vector<CrustaceanLogVersion> ends;
	for (const auto& end : epochEnds) {
		ends.push_back({ end.version, end.sub, 0 });
	}
	CrustaceanCursorSettings knobs = settings();
	crustacean =
	    makeReference<CrustaceanReaderCursor>(crustacean_cursor_of_epochs(&knobs, itemsOf(handles), itemsOf(ends)));
}

ILogSystem::BufferedCursor::BufferedCursor(std::vector<Reference<IPeekCursor>> cursors,
                                           Version begin,
                                           Version end,
                                           bool withTags,
                                           bool collectTags,
                                           bool canDiscardPopped) {
	std::vector<const CrustaceanCursorHandle*> handles = CrustaceanReaderCursor::handlesOf(cursors);
	CrustaceanIntake intake{ begin, end, collectTags, canDiscardPopped };
	CrustaceanCursorSettings knobs = settings();
	crustacean = makeReference<CrustaceanReaderCursor>(crustacean_cursor_of_cursors(&knobs, itemsOf(handles), &intake));
}

ILogSystem::BufferedCursor::BufferedCursor(
    std::vector<Reference<AsyncVar<OptionalInterface<TLogInterface>>>> const& logServers,
    Tag tag,
    Version begin,
    Version end,
    bool parallelGetMore) {
	std::vector<CrustaceanLog*> logs = logsOf(logServers);
	CrustaceanCursorSettings knobs = settings();
	crustacean = makeReference<CrustaceanReaderCursor>(
	    crustacean_cursor_of_servers(&knobs, itemsOf(logs), stretch(tag, begin, end, false, parallelGetMore)));
}

extern "C" {

CrustaceanPage* crustacean_page_create() {
	return makeReference<CrustaceanPage>().extractPtr();
}
CrustaceanPage* crustacean_page_compose(CrustaceanKey contents) {
	auto page = makeReference<CrustaceanPage>();
	page->reply.messages = StringRef(page->reply.arena, toRef(contents));
	return page.extractPtr();
}
void crustacean_page_retain(CrustaceanPage* page) {
	page->addref();
}
void crustacean_page_release(CrustaceanPage* page) {
	page->delref();
}
CrustaceanReaderPeekReply crustacean_page_reply(const CrustaceanPage* page) {
	const TLogPeekReply& reply = page->reply;
	return { toCrustacean(reply.messages),
		     reply.begin.present() ? reply.begin.get() : 0,
		     reply.end,
		     reply.popped.present() ? reply.popped.get() : 0,
		     reply.maxKnownVersion,
		     reply.minKnownCommittedVersion,
		     reply.begin.present(),
		     reply.popped.present(),
		     reply.onlySpilled };
}

void crustacean_log_retain(CrustaceanLog* log) {
	if (log) {
		log->addref();
	}
}
void crustacean_log_release(CrustaceanLog* log) {
	if (log) {
		log->delref();
	}
}
int32_t crustacean_log_identity(const CrustaceanLog* log, uint64_t* identity) {
	bool present = log && log->get().present();
	store(present ? log->get().id() : UID(), identity);
	return present;
}
Future<Void>* crustacean_log_change(const CrustaceanLog* log) {
	return new Future<Void>(log ? log->onChange() : Never());
}
CrustaceanOutcome crustacean_log_address(const CrustaceanLog* log, int32_t streams) {
	return attempted([&]() { return new NetworkAddress(doorOf(log, streams).getPrimaryAddress()); });
}
CrustaceanOperation* crustacean_log_request(const CrustaceanLog* log,
                                            CrustaceanReaderPeek peek,
                                            int32_t priority,
                                            CrustaceanPage* landing) {
	Optional<std::pair<UID, int>> sequence;
	if (peek.sequenced) {
		sequence = std::make_pair(UID(peek.cursor[0], peek.cursor[1]), int(peek.sequence));
	}
	return toOperation(guarded([&]() {
		Future<TLogPeekReply> reply = log->get().interf().peekMessages.getReply(
		    TLogPeekRequest(peek.begin, toTag(peek.tag), peek.answerWhenEmpty, peek.onlySpilled, sequence),
		    TaskPriority(priority));
		return map(reply, [page = Reference<CrustaceanPage>::addRef(landing)](const TLogPeekReply& received) {
			page->reply = received;
			return Void();
		});
	}));
}
CrustaceanOutcome crustacean_log_stream(const CrustaceanLog* log, CrustaceanReaderPeek peek) {
	return attempted([&]() {
		return new CrustaceanPeekStream(log->get().interf().peekStreamMessages.getReplyStream(TLogPeekStreamRequest(
		    peek.begin, toTag(peek.tag), peek.answerWhenEmpty, std::numeric_limits<int>::max())));
	});
}
int32_t crustacean_log_available(const CrustaceanLog* log, int32_t streams) {
	return IFailureMonitor::failureMonitor().getState(doorOf(log, streams)).isAvailable();
}
CrustaceanOperation* crustacean_log_becomes(const CrustaceanLog* log, int32_t streams, int32_t failed) {
	return toOperation(guarded([&]() {
		return IFailureMonitor::failureMonitor().onStateEqual(doorOf(log, streams), FailureStatus(bool(failed)));
	}));
}

CrustaceanOperation* crustacean_signal_wait(const Future<Void>* signal) {
	return toOperation(*signal);
}
void crustacean_reader_signal_drop(Future<Void>* signal) {
	delete signal;
}
Standalone<StringRef>* crustacean_address_text(const NetworkAddress* address) {
	return new Standalone<StringRef>(StringRef(address->toString()));
}
void crustacean_address_reset(const NetworkAddress* address) {
	FlowTransport::transport().resetConnection(*address);
}
void crustacean_address_drop(NetworkAddress* address) {
	delete address;
}
CrustaceanOperation* crustacean_stream_next(CrustaceanPeekStream* stream, CrustaceanPage* landing) {
	return toOperation(map(waitAndForward(stream->getFuture()),
	                       [page = Reference<CrustaceanPage>::addRef(landing)](const TLogPeekStreamReply& received) {
		                       page->reply = received.rep;
		                       return Void();
	                       }));
}
void crustacean_stream_drop(CrustaceanPeekStream* stream) {
	delete stream;
}

void crustacean_log_set_retain(LogSet* set) {
	set->addref();
}
void crustacean_log_set_release(LogSet* set) {
	set->delref();
}
int32_t crustacean_log_set_satisfied(LogSet* set, CrustaceanReaderItems<size_t> servers) {
	std::vector<LocalityEntry> locations;
	for (size_t i = 0; i < servers.count; i++) {
		locations.push_back(set->logEntryArray[servers.first[i]]);
	}
	return set->satisfiesPolicy(locations);
}

void crustacean_random_identity(uint64_t* identity) {
	store(deterministicRandom()->randomUniqueID(), identity);
}
double crustacean_partitions_end() {
	return g_network->isSimulated() ? g_simulator->connectionFailureEnableTime + FLOW_KNOBS->SIM_SPEEDUP_AFTER_SECONDS
	                                : std::numeric_limits<double>::infinity();
}
}
