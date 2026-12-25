#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanWindow.h"
#include "fdbclient/CommitTransaction.h"

struct CrustaceanWishes;
struct CrustaceanLearned;

struct CrustaceanMutation {
	CrustaceanKey first, second;
	uint8_t type;
};
struct CrustaceanGlimpse {
	CrustaceanKey key;
	size_t prefix;
};
struct CrustaceanReceiver {
	void* context;
	void (*set)(void* context, CrustaceanKey key, CrustaceanKey value);
	void (*clear)(void* context, CrustaceanSpan requested, CrustaceanSpan widened);
};

extern "C" {
CrustaceanWishes* crustacean_wishes_open(int32_t widening, size_t longestValue);
void crustacean_wishes_close(CrustaceanWishes*);
void crustacean_wishes_expect(CrustaceanWishes*, CrustaceanMutation);
CrustaceanLearned* crustacean_wishes_settle(CrustaceanWishes*);

void crustacean_foresight_close(CrustaceanLearned*);
size_t crustacean_foresight_ends(const CrustaceanLearned*);
CrustaceanKey crustacean_foresight_end(const CrustaceanLearned*, size_t index);
size_t crustacean_foresight_glimpses(const CrustaceanLearned*);
CrustaceanGlimpse crustacean_foresight_glimpse(const CrustaceanLearned*, size_t index);
void crustacean_foresight_learn_next_key(CrustaceanLearned*, CrustaceanKey);
void crustacean_foresight_learn_value(CrustaceanLearned*, const CrustaceanKey*);
CrustaceanOutcome crustacean_foresight_effect(const CrustaceanLearned*,
                                     const CrustaceanRecent*,
                                     CrustaceanMutation,
                                     CrustaceanKey trustedEnd,
                                     CrustaceanReceiver);
}

struct CrustaceanEffect {
	Arena& arena;
	Optional<MutationRef> requested, applied;

	static void set(void* self, CrustaceanKey key, CrustaceanKey value) {
		CrustaceanEffect& effect = *static_cast<CrustaceanEffect*>(self);
		effect.applied = effect.requested =
		    MutationRef(effect.arena, MutationRef(MutationRef::SetValue, toRef(key), toRef(value)));
	}
	static void clear(void* self, CrustaceanSpan requested, CrustaceanSpan widened) {
		CrustaceanEffect& effect = *static_cast<CrustaceanEffect*>(self);
		effect.requested = copy(effect.arena, requested);
		effect.applied = copy(effect.arena, widened);
	}

	void inheritChecksum(MutationRef const& mutation) {
		if (requested.present()) {
			requested.get().checksum = mutation.checksum;
			requested.get().accumulativeChecksumIndex = mutation.accumulativeChecksumIndex;
		}
	}

private:
	static MutationRef copy(Arena& arena, CrustaceanSpan const& span) {
		return MutationRef(arena, MutationRef(MutationRef::ClearRange, toRef(span.begin), toRef(span.end)));
	}
};

struct UpdateEagerReadInfo {
	Arena arena;
	bool enableClearRangeEagerReads;

	explicit UpdateEagerReadInfo(bool enableClearRangeEagerReads)
	  : enableClearRangeEagerReads(enableClearRangeEagerReads),
	    wishes(crustacean_wishes_open(enableClearRangeEagerReads, CLIENT_KNOBS->VALUE_SIZE_LIMIT),
	           crustacean_wishes_close),
	    learned(nullptr, crustacean_foresight_close) {}

	void addMutations(VectorRef<MutationRef> const& mutations) {
		for (auto& mutation : mutations) {
			addMutation(mutation);
		}
	}
	void addMutation(MutationRef const& mutation) {
		if (mutation.type == MutationRef::ClearRange || isAtomicOp(MutationRef::Type(mutation.type))) {
			crustacean_wishes_expect(wishes.get(), raw(mutation));
		}
	}

	void settle() { learned.reset(crustacean_wishes_settle(wishes.release())); }
	size_t ends() const { return crustacean_foresight_ends(learned.get()); }
	KeyRef end(size_t index) const { return toRef(crustacean_foresight_end(learned.get(), index)); }
	size_t glimpses() const { return crustacean_foresight_glimpses(learned.get()); }
	CrustaceanGlimpse glimpse(size_t index) const { return crustacean_foresight_glimpse(learned.get(), index); }

	void learnNextKey(KeyRef key) { crustacean_foresight_learn_next_key(learned.get(), toCrustacean(key)); }
	void learnValue(Optional<Value> const& value) {
		CrustaceanKey found = value.present() ? toCrustacean(value.get()) : CrustaceanKey{ nullptr, 0 };
		crustacean_foresight_learn_value(learned.get(), value.present() ? &found : nullptr);
	}

	CrustaceanEffect effect(MutationRef const& mutation,
	                        CrustaceanWindow const& window,
	                        KeyRef trustedEnd,
	                        Arena& arena) const {
		CrustaceanEffect effect{ arena, {}, {} };
		if (mutation.type == MutationRef::SetValue) {
			effect.applied = effect.requested = mutation;
		} else {
			demand(crustacean_foresight_effect(learned.get(),
			                                   window.handle(),
			                                   raw(mutation),
			                                   toCrustacean(trustedEnd),
			                                   { &effect, CrustaceanEffect::set, CrustaceanEffect::clear }));
			effect.inheritChecksum(mutation);
		}
		return effect;
	}

private:
	static CrustaceanMutation raw(MutationRef const& mutation) {
		return { toCrustacean(mutation.param1), toCrustacean(mutation.param2), mutation.type };
	}

	std::unique_ptr<CrustaceanWishes, void (*)(CrustaceanWishes*)> wishes;
	std::unique_ptr<CrustaceanLearned, void (*)(CrustaceanLearned*)> learned;
};
