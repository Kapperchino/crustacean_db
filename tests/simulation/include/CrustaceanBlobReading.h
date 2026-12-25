#pragma once
#include "CrustaceanBlobItems.h"

struct CrustaceanBlobFrontier {
	Version streamed, pendingDelta, durableDelta, pendingSnapshot, durableSnapshot;
};
struct CrustaceanBlobWait {
	enum Kind : uint32_t { Nothing, Stream, Delta, Snapshot } kind;
	Version version;
};
struct CrustaceanBlobDeltaWindow {
	size_t first, end;
};
enum class CrustaceanBlobSource : uint32_t { Active, Past, Purged };
struct CrustaceanBlobRetention {
	int64_t granularity;
	size_t most;
};
struct CrustaceanBlobRawCatchup;
struct CrustaceanBlobRawHorizon;

extern "C" {
CrustaceanBlobSource crustacean_read_source(Version read, Version activeSince, Version firstSnapshot);
CrustaceanBlobDeltaWindow crustacean_read_buffered(CrustaceanBlobItems<MutationsAndVersionRef>, Version since, Version until);
CrustaceanBlobRawCatchup* crustacean_catchup_new(Version read);
void crustacean_catchup_drop(CrustaceanBlobRawCatchup*);
CrustaceanBlobWait crustacean_catchup_next(CrustaceanBlobRawCatchup*, const CrustaceanBlobFrontier*);
CrustaceanBlobRawHorizon* crustacean_horizon_new(CrustaceanBlobRetention);
void crustacean_horizon_drop(CrustaceanBlobRawHorizon*);
uint32_t crustacean_horizon_note(CrustaceanBlobRawHorizon*, Version read);
Version crustacean_horizon_covering(const CrustaceanBlobRawHorizon*, Version);
}

struct CrustaceanBlobDeltaLayout {
	uintptr_t mutations[2];
	Version version, knownCommittedVersion;
};
static_assert(sizeof(MutationsAndVersionRef) == sizeof(CrustaceanBlobDeltaLayout));
static_assert(sizeof(VectorRef<MutationRef>) == sizeof(CrustaceanBlobDeltaLayout::mutations));

class CrustaceanBlobCatchup {
public:
	CrustaceanBlobCatchup() = default;
	explicit CrustaceanBlobCatchup(Version read) : raw(crustacean_catchup_new(read)) {}

	Future<Void> next(const Reference<GranuleMetadata>& metadata) {
		Reference<ChangeFeedData> feed = metadata->activeCFData.get();
		CrustaceanBlobFrontier frontier{ feed->getVersion(),
			                         metadata->pendingDeltaVersion,
			                         metadata->durableDeltaVersion.get(),
			                         metadata->pendingSnapshotVersion,
			                         metadata->durableSnapshotVersion.get() };
		CrustaceanBlobWait wait = crustacean_catchup_next(raw.get(), &frontier);
		switch (wait.kind) {
		case CrustaceanBlobWait::Stream:
			return feed->whenAtLeast(wait.version);
		case CrustaceanBlobWait::Delta:
			return metadata->durableDeltaVersion.whenAtLeast(wait.version);
		case CrustaceanBlobWait::Snapshot:
			return metadata->durableSnapshotVersion.whenAtLeast(wait.version);
		case CrustaceanBlobWait::Nothing:
			return Future<Void>();
		}
	}

private:
	struct Drop {
		void operator()(CrustaceanBlobRawCatchup* raw) const { crustacean_catchup_drop(raw); }
	};
	std::unique_ptr<CrustaceanBlobRawCatchup, Drop> raw;
};

class CrustaceanBlobHorizon : NonCopyable {
public:
	CrustaceanBlobHorizon()
	  : raw(crustacean_horizon_new({ SERVER_KNOBS->BLOB_WORKER_GRV_HISTORY_MIN_VERSION_GRANULARITY,
	                                 size_t(SERVER_KNOBS->BLOB_WORKER_GRV_HISTORY_MAX_SIZE) })) {}
	~CrustaceanBlobHorizon() { crustacean_horizon_drop(raw); }

	bool note(Version read) { return crustacean_horizon_note(raw, read); }
	Version covering(Version version) const { return crustacean_horizon_covering(raw, version); }

private:
	CrustaceanBlobRawHorizon* raw;
};
