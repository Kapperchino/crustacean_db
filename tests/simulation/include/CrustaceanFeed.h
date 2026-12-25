#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/CommitTransaction.h"

enum class CrustaceanVisible : uint32_t { Nothing, Whole, Part };
struct CrustaceanClip {
	CrustaceanSpan range;
	CrustaceanVisible visible;
};

extern "C" {
CrustaceanClip crustacean_feed_clip_key(CrustaceanSpan range, CrustaceanKey key);
CrustaceanClip crustacean_feed_clip_range(CrustaceanSpan range, CrustaceanSpan clear);
}

inline CrustaceanClip clipMutation(KeyRangeRef range, MutationRef const& mutation) {
	CrustaceanSpan audience{ toCrustacean(range.begin), toCrustacean(range.end) };
	ASSERT(mutation.type == MutationRef::SetValue || mutation.type == MutationRef::ClearRange);
	return mutation.type == MutationRef::SetValue
	           ? crustacean_feed_clip_key(audience, toCrustacean(mutation.param1))
	           : crustacean_feed_clip_range(audience, { toCrustacean(mutation.param1), toCrustacean(mutation.param2) });
}
