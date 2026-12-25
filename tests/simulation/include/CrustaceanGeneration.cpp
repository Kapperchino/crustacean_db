#include "CrustaceanGeneration.h"
#include "flow/genericactors.actor.h"

namespace {

struct Sentry {
	static Sentry& of(void* context) { return *static_cast<Sentry*>(context); }

	UID id;
	Promise<Void> fullyRecovered;
	Future<Void> conflict, switched;
};

Future<Void> standGuard(Sentry sentry) {
	const CrustaceanSentry raw{
		new Sentry(sentry),
		{ sentry.id.first(), sentry.id.second() },
		[](void* context) { return toOperation(Sentry::of(context).conflict); },
		[](void* context) { return toOperation(Sentry::of(context).switched); },
		[](void* context) -> int32_t { return Sentry::of(context).fullyRecovered.isSet(); },
		[](void* context) { delete &Sentry::of(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_guard_generation(raw, completion); });
}

DBCoreState decode(const Value& raw) {
	return raw.size() ? BinaryReader::fromStringRef<DBCoreState>(raw, IncludeVersion()) : DBCoreState();
}

} // namespace

struct CrustaceanLibrary {
	static CrustaceanLibrary& of(void* context) { return *static_cast<CrustaceanLibrary*>(context); }

	UID id() const { return state.dbgid; }

	Future<Void> guard() const {
		return standGuard({ id(), state.fullyRecovered, state.cstate.onConflict(), state.switchedState.getFuture() });
	}

	CrustaceanOperation* load() {
		return toOperation(map(state.cstate.read(), [this](const Value& value) {
			raw = value;
			return Void();
		}));
	}

	int32_t enlist() const {
		Future<Void> conflict = guard();
		if (conflict.isReady() && conflict.isError()) {
			return conflict.getError().code();
		}
		state.addActor.send(conflict);
		return error_code_success;
	}

	void restore() const {
		if (raw.size()) {
			state.prevDBState = decode(raw);
			state.myDBState = state.prevDBState;
		}
	}

	CrustaceanOperation* store() const {
		const ProtocolVersion version = SERVER_KNOBS->RECORD_RECOVER_AT_IN_CSTATE
		                                    ? ProtocolVersion::withGcTxnGenerations()
		                                    : ProtocolVersion::withEncryptionAtRest();
		return toOperation(state.cstate.setExclusive(BinaryWriter::toValue(next, IncludeVersion(version))));
	}

	void reopen() const {
		state.switchedState.send(Void());
		state.cstate = MovableCoordinatedState(state.coordinators);
	}

	CrustaceanOperation* reread() const {
		return toOperation(
		    map(state.cstate.read(), [this](const Value& value) -> int64_t { return decode(value) != next; }));
	}

	void reenlist() const {
		state.switchedState = Promise<Void>();
		state.addActor.send(guard());
	}

	ReusableCoordinatedState& state;
	DBCoreState next;
	Value raw;
};

namespace {

CrustaceanArchive archiveOf(ReusableCoordinatedState& state, const DBCoreState& next) {
	using Library = CrustaceanLibrary;
	const auto library = new Library{ state, next, Value() };
	return {
		library,
		{ library->id().first(), library->id().second() },
		[](void* context) { return Library::of(context).load(); },
		[](void* context) { return Library::of(context).enlist(); },
		[](void* context) { return crustaceanAttempt([&] { Library::of(context).restore(); }); },
		[](void* context) -> int32_t { return Library::of(context).state.finalWriteStarted; },
		[](void* context) { Library::of(context).state.finalWriteStarted = true; },
		[](void* context) { return Library::of(context).store(); },
		[](void* context) { Library::of(context).state.myDBState = Library::of(context).next; },
		[](void* context) { Library::of(context).reopen(); },
		[](void* context) { return Library::of(context).reread(); },
		[](void* context) { Library::of(context).reenlist(); },
		[](void* context) { Library::of(context).state.fullyRecovered.send(Void()); },
		[](void* context) { delete &Library::of(context); },
	};
}

} // namespace

Future<Void> crustaceanReadGeneration(ReusableCoordinatedState& state) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_read_generation(archiveOf(state, DBCoreState()), completion);
	});
}

Future<Void> crustaceanWriteGeneration(ReusableCoordinatedState& state,
                                       const DBCoreState& next,
                                       CrustaceanFinality finality) {
	state.previousWrite = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_write_generation(archiveOf(state, next), finality, completion);
	});
	return state.previousWrite;
}
