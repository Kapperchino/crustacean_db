#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/VersionedMap.h"

struct CrustaceanRecent;

enum class CrustaceanTrace : uint32_t { Unseen, Cleared, Value };
struct CrustaceanStorageSighting {
	CrustaceanKey value;
	CrustaceanTrace trace;
};

enum class CrustaceanStorageMark : uint32_t { Absent, Set, Clear };
struct CrustaceanStorageEntry {
	CrustaceanKey key, clearedTo;
	int64_t inserted;
	CrustaceanStorageMark mark;
};
struct CrustaceanShape {
	size_t entries, height;
	uint32_t ordered;
};

enum class CrustaceanStoragePlacement : uint32_t { Beside, Splitting };

extern "C" {
CrustaceanRecent* crustacean_window_open();
void crustacean_window_close(CrustaceanRecent*);
void crustacean_window_advance(CrustaceanRecent*, int64_t version);
void crustacean_window_rewind(CrustaceanRecent*, int64_t oldest);
uint64_t crustacean_window_forget(CrustaceanRecent*, int64_t oldest, int32_t priority, CrustaceanCompletion);
CrustaceanStorageSighting crustacean_window_find(const CrustaceanRecent*, int64_t version, CrustaceanKey);
CrustaceanKey crustacean_window_overhang(const CrustaceanRecent*, CrustaceanKey end);
void crustacean_window_exclude(CrustaceanRecent*, CrustaceanSpan);
CrustaceanStorageEntry crustacean_window_first_from(const CrustaceanRecent*, CrustaceanKey);
CrustaceanStorageEntry crustacean_window_first_after(const CrustaceanRecent*, CrustaceanKey);
CrustaceanStorageEntry crustacean_window_last_before(const CrustaceanRecent*, CrustaceanKey);
CrustaceanShape crustacean_window_shape(const CrustaceanRecent*);
}

inline CrustaceanSpan toSpan(KeyRef begin, KeyRef end) {
	return { toCrustacean(begin), toCrustacean(end) };
}

class CrustaceanLatest {
public:
	class iterator {
	public:
		iterator(const CrustaceanRecent* recent, CrustaceanStorageEntry entry) : recent(recent), entry(entry) {}

		KeyRef key() const { return toRef(entry.key); }
		Version insertVersion() const { return entry.inserted; }
		bool isClearTo() const { return entry.mark == CrustaceanStorageMark::Clear; }
		KeyRef getEndKey() const { return toRef(entry.clearedTo); }
		const iterator* operator->() const { return this; }

		iterator& operator++() {
			entry = crustacean_window_first_after(recent, entry.key);
			return *this;
		}
		iterator& operator--() {
			ASSERT(entry.mark != CrustaceanStorageMark::Absent);
			entry = crustacean_window_last_before(recent, entry.key);
			return *this;
		}
		bool operator==(iterator const& other) const { return entry.mark == other.entry.mark && key() == other.key(); }
		bool operator!=(iterator const& other) const { return !(*this == other); }

	private:
		const CrustaceanRecent* recent;
		CrustaceanStorageEntry entry;
	};

	explicit CrustaceanLatest(const CrustaceanRecent* recent) : recent(recent) {}

	iterator begin() const { return lower_bound(KeyRef()); }
	iterator end() const { return iterator(recent, CrustaceanStorageEntry()); }
	iterator lower_bound(KeyRef key) const {
		return iterator(recent, crustacean_window_first_from(recent, toCrustacean(key)));
	}
	void validate() const {
		CrustaceanShape shape = crustacean_window_shape(recent);
		ASSERT(shape.ordered);
		if (shape.height > 100) {
			TraceEvent(SevWarnAlways, "DiabolicalPTreeSize")
			    .detail("Size", int(shape.entries))
			    .detail("Height", int(shape.height));
		}
	}

private:
	const CrustaceanRecent* recent;
};

class CrustaceanWindow : NonCopyable {
public:
	typedef CrustaceanLatest ViewAtVersion;
	typedef VersionedMap<KeyRef, ValueOrClearToRef>::PTreeT PTreeT;

	CrustaceanWindow() : latestVersion(0), oldestVersion(0), recent(crustacean_window_open()) {}
	~CrustaceanWindow() { crustacean_window_close(recent); }

	Version getLatestVersion() const { return latestVersion; }
	Version getOldestVersion() const { return oldestVersion; }

	void createNewVersion(Version version) {
		crustacean_window_advance(recent, version);
		latestVersion = version;
	}
	void forgetVersionsBefore(Version oldest) {
		crustacean_window_rewind(recent, oldest);
		oldestVersion = oldest;
	}
	Future<Void> forgetVersionsBeforeAsync(Version oldest, TaskPriority priority) {
		oldestVersion = oldest;
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_window_forget(recent, oldest, int32_t(priority), completion);
		});
	}

	CrustaceanStorageSighting find(Version version, KeyRef key) const {
		return crustacean_window_find(recent, version, toCrustacean(key));
	}

	Optional<KeyRef> overhang(KeyRef end) const {
		CrustaceanKey found = crustacean_window_overhang(recent, toCrustacean(end));
		return found.first ? Optional<KeyRef>(toRef(found)) : Optional<KeyRef>();
	}
	void exclude(KeyRangeRef range) { crustacean_window_exclude(recent, toSpan(range.begin, range.end)); }
	CrustaceanLatest atLatest() const { return CrustaceanLatest(recent); }

	const CrustaceanRecent* handle() const { return recent; }
	CrustaceanRecent* handle() { return recent; }

	Version latestVersion;

private:
	Version oldestVersion;
	CrustaceanRecent* const recent;
};
