#pragma once
#include "CrustaceanWindow.h"
#include "fdbclient/CommitTransaction.h"

struct CrustaceanPages;
struct CrustaceanWritten {
	CrustaceanKey first, second;
	uint8_t type;
};
struct CrustaceanStorageRetired {
	size_t writes, payload;
};

extern "C" {
CrustaceanPages* crustacean_storage_journal_create();
void crustacean_storage_journal_destroy(CrustaceanPages*);
uint32_t crustacean_storage_journal_open(CrustaceanPages*, int64_t version);
CrustaceanWritten crustacean_storage_journal_set(CrustaceanPages*, int64_t version, CrustaceanKey key, CrustaceanKey value);
CrustaceanWritten crustacean_storage_journal_clear(CrustaceanPages*, int64_t version, CrustaceanSpan);
CrustaceanStoragePlacement crustacean_storage_journal_apply_last(const CrustaceanPages*, CrustaceanRecent*, int64_t version);
int64_t crustacean_storage_journal_first_version(const CrustaceanPages*);
int64_t crustacean_storage_journal_next_version(const CrustaceanPages*, int64_t after);
void crustacean_storage_journal_read(const CrustaceanPages*,
                             int64_t version,
                             void* context,
                             void (*receive)(void* context, CrustaceanWritten));
CrustaceanStorageRetired crustacean_storage_journal_retire_first(CrustaceanPages*, CrustaceanRecent*);
}

struct CrustaceanStoragePage {
	Version version;
};

class CrustaceanJournal : NonCopyable {
public:
	CrustaceanJournal() : pages(crustacean_storage_journal_create()) {}
	~CrustaceanJournal() { crustacean_storage_journal_destroy(pages); }

	bool open(Version version) { return crustacean_storage_journal_open(pages, version); }
	MutationRef append(Version version, MutationRef const& mutation) {
		CrustaceanKey first = toCrustacean(mutation.param1), second = toCrustacean(mutation.param2);
		ASSERT(mutation.type == MutationRef::SetValue || mutation.type == MutationRef::ClearRange);
		return toMutation(mutation.type == MutationRef::SetValue
		                      ? crustacean_storage_journal_set(pages, version, first, second)
		                      : crustacean_storage_journal_clear(pages, version, { first, second }));
	}
	CrustaceanStoragePlacement applyLast(CrustaceanWindow& window, Version version) const {
		return crustacean_storage_journal_apply_last(pages, window.handle(), version);
	}

	Version firstVersion() const { return crustacean_storage_journal_first_version(pages); }
	Version nextVersion(Version after) const { return crustacean_storage_journal_next_version(pages, after); }
	Standalone<VerUpdateRef> read(Version version) const {
		Standalone<VerUpdateRef> page;
		page.version = version;
		crustacean_storage_journal_read(pages, version, &page, [](void* context, CrustaceanWritten written) {
			auto& page = *static_cast<Standalone<VerUpdateRef>*>(context);
			page.mutations.push_back(page.arena(), toMutation(written));
		});
		return page;
	}
	CrustaceanStorageRetired retireFirst(CrustaceanWindow& window) {
		return crustacean_storage_journal_retire_first(pages, window.handle());
	}

private:
	static MutationRef toMutation(CrustaceanWritten const& written) {
		return MutationRef(MutationRef::Type(written.type), toRef(written.first), toRef(written.second));
	}

	CrustaceanPages* const pages;
};
