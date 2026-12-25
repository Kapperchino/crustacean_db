#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/VersionedMap.h"

struct CrustaceanVersions;
struct CrustaceanView;
struct CrustaceanChange {
	CrustaceanKey key, item;
	int64_t inserted;
	uint8_t kind;
};
struct CrustaceanEnds {
	CrustaceanKey begin, end;
};
extern "C" {
CrustaceanVersions* crustacean_versions_create();
void crustacean_versions_destroy(CrustaceanVersions*);
void crustacean_versions_advance(CrustaceanVersions*, int64_t version);
void crustacean_versions_forget(CrustaceanVersions*, int64_t oldest);
void crustacean_versions_insert(CrustaceanVersions*, CrustaceanChange);
void crustacean_versions_erase(CrustaceanVersions*, CrustaceanEnds);
CrustaceanView* crustacean_view_create(const CrustaceanVersions*, int64_t version);
void crustacean_view_destroy(CrustaceanView*);
size_t crustacean_view_count(const CrustaceanView*);
size_t crustacean_view_rank(const CrustaceanView*, CrustaceanKey);
CrustaceanChange crustacean_view_at(const CrustaceanView*, size_t index);
}

class CrustaceanVersionedMap : NonCopyable {
	typedef VersionedMap<KeyRef, ValueOrClearToRef> Twin;
	typedef std::shared_ptr<CrustaceanView> View;
#ifdef CRUSTACEAN_SHADOW
	typedef Twin::iterator TwinIterator;
	typedef Twin::ViewAtVersion TwinView;
#else
	struct TwinIterator {
		void operator++() {}
		void operator--() {}
	};
	struct TwinView {
		TwinIterator begin() const { return {}; }
		TwinIterator end() const { return {}; }
		TwinIterator find(KeyRef) const { return {}; }
		TwinIterator lower_bound(KeyRef) const { return {}; }
		TwinIterator upper_bound(KeyRef) const { return {}; }
		TwinIterator lastLessOrEqual(KeyRef) const { return {}; }
		TwinIterator lastLess(KeyRef) const { return {}; }
		void validate() {}
	};
#endif

public:
	typedef Twin::PTreeT PTreeT;
	static const int overheadPerItem = Twin::overheadPerItem;

	class iterator {
	public:
		iterator(View const& view, size_t index, TwinIterator const& twin)
		  : view(view), count(crustacean_view_count(view.get())), index(index), entry(ValueOrClearToRef::value(ValueRef())),
		    inserted(invalidVersion), twin(twin) {
			load();
		}

		KeyRef const& key() const { return position; }
		Version insertVersion() const { return inserted; }
		operator bool() const { return index != count; }
		bool operator<(const KeyRef& key) const { return position < key; }
		ValueOrClearToRef const& operator*() const { return entry; }
		ValueOrClearToRef const* operator->() const { return &entry; }
		void operator++() {
			index = index == count ? 0 : index + 1;
			++twin;
			load();
		}
		void operator--() {
			index = index == 0 ? count : index - 1;
			--twin;
			load();
		}
		bool operator==(const iterator& other) const {
			return *this && other ? index == other.index : bool(*this) == bool(other);
		}
		bool operator!=(const iterator& other) const { return !(*this == other); }

	private:
		friend class CrustaceanVersionedMap;

		void load() {
			if (*this) {
				CrustaceanChange change = crustacean_view_at(view.get(), index);
				StringRef item(change.item.first, change.item.count);
				position = KeyRef(change.key.first, change.key.count);
				entry = change.kind ? ValueOrClearToRef::clearTo(item) : ValueOrClearToRef::value(item);
				inserted = change.inserted;
			}
#ifdef CRUSTACEAN_SHADOW
			UNSTOPPABLE_ASSERT(bool(*this) == bool(twin));
			if (*this) {
				UNSTOPPABLE_ASSERT(position == twin.key());
				UNSTOPPABLE_ASSERT(inserted == twin.insertVersion());
				UNSTOPPABLE_ASSERT(entry.isClearTo() == twin->isClearTo());
				UNSTOPPABLE_ASSERT(entry.isClearTo() ? entry.getEndKey() == twin->getEndKey()
				                                     : entry.getValue() == twin->getValue());
				position = twin.key();
				entry = *twin;
			}
#endif
		}

		View view;
		size_t count, index;
		KeyRef position;
		ValueOrClearToRef entry;
		Version inserted;
		TwinIterator twin;
	};

	class ViewAtVersion {
	public:
		ViewAtVersion(View const& view, TwinView const& twin) : view(view), twin(twin) {}

		iterator begin() const { return iterator(view, 0, twin.begin()); }
		iterator end() const { return iterator(view, count(), twin.end()); }
		iterator find(const KeyRef& key) const {
			return iterator(view, contains(key) ? rank(key) : count(), twin.find(key));
		}
		iterator lower_bound(const KeyRef& key) const { return iterator(view, rank(key), twin.lower_bound(key)); }
		iterator upper_bound(const KeyRef& key) const { return iterator(view, after(key), twin.upper_bound(key)); }
		iterator lastLessOrEqual(const KeyRef& key) const {
			return iterator(view, before(after(key)), twin.lastLessOrEqual(key));
		}
		iterator lastLess(const KeyRef& key) const { return iterator(view, before(rank(key)), twin.lastLess(key)); }
		void validate() { twin.validate(); }

	private:
		size_t count() const { return crustacean_view_count(view.get()); }
		size_t rank(const KeyRef& key) const { return crustacean_view_rank(view.get(), toCrustacean(key)); }
		size_t before(size_t index) const { return index == 0 ? count() : index - 1; }
		size_t after(const KeyRef& key) const { return rank(key) + (contains(key) ? 1 : 0); }
		bool contains(const KeyRef& key) const {
			size_t index = rank(key);
			if (index == count()) {
				return false;
			}
			CrustaceanKey found = crustacean_view_at(view.get(), index).key;
			return KeyRef(found.first, found.count) == key;
		}

		View view;
		TwinView twin;
	};

	CrustaceanVersionedMap() : oldestVersion(0), latestVersion(0), versions(crustacean_versions_create()) {}
	~CrustaceanVersionedMap() { crustacean_versions_destroy(versions); }

	Version getLatestVersion() const { return latestVersion; }
	Version getOldestVersion() const { return oldestVersion; }

	void createNewVersion(Version version) {
		ASSERT(version >= latestVersion);
		if (version > latestVersion) {
			latestVersion = version;
			crustacean_versions_advance(versions, version);
		}
#ifdef CRUSTACEAN_SHADOW
		twin.createNewVersion(version);
#endif
	}

	void forgetVersionsBefore(Version oldest) {
		forget(oldest);
#ifdef CRUSTACEAN_SHADOW
		twin.forgetVersionsBefore(oldest);
#endif
	}

	Future<Void> forgetVersionsBeforeAsync(Version oldest, TaskPriority taskID = TaskPriority::DefaultYield) {
		forget(oldest);
#ifdef CRUSTACEAN_SHADOW
		return twin.forgetVersionsBeforeAsync(oldest, taskID);
#else
		return Void();
#endif
	}

	void insert(const KeyRef& key, const ValueOrClearToRef& change) { insert(key, change, latestVersion); }
	void insert(const KeyRef& key, const ValueOrClearToRef& change, Version insertAt) {
		crustacean_versions_insert(versions,
		                           { toCrustacean(key),
		                             toCrustacean(change.isClearTo() ? change.getEndKey() : change.getValue()),
		                             insertAt,
		                             uint8_t(change.isClearTo()) });
#ifdef CRUSTACEAN_SHADOW
		twin.insert(key, change, insertAt);
#endif
	}

	void erase(const KeyRef& begin, const KeyRef& end) {
		crustacean_versions_erase(versions, { toCrustacean(begin), toCrustacean(end) });
#ifdef CRUSTACEAN_SHADOW
		twin.erase(begin, end);
#endif
	}
	void erase(iterator const& item) {
		Key key = item.key();
		Key end = keyAfter(key);
		crustacean_versions_erase(versions, { toCrustacean(key), toCrustacean(end) });
#ifdef CRUSTACEAN_SHADOW
		twin.erase(item.twin);
#endif
	}

	ViewAtVersion at(Version requested) const {
		Version version = requested == ::latestVersion ? latestVersion : requested;
		View view(crustacean_view_create(versions, version), crustacean_view_destroy);
#ifdef CRUSTACEAN_SHADOW
		return ViewAtVersion(view, twin.at(version));
#else
		return ViewAtVersion(view, TwinView());
#endif
	}
	ViewAtVersion atLatest() const { return at(::latestVersion); }

	bool isClearContaining(ViewAtVersion const& view, KeyRef key) const {
		iterator i = view.lastLessOrEqual(key);
		return i && i->isClearTo() && i->getEndKey() > key;
	}

	Version oldestVersion, latestVersion;

private:
	void forget(Version oldest) {
		ASSERT(oldest <= latestVersion);
		crustacean_versions_forget(versions, oldest);
		oldestVersion = oldest;
	}

	CrustaceanVersions* const versions;
#ifdef CRUSTACEAN_SHADOW
	Twin twin;
#endif
};
