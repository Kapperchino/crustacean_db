#pragma once
#include "CrustaceanDatabase.h"
#include "fdbclient/FDBTypes.h"

template <class T>
struct CrustaceanItems {
	const T* first;
	size_t count;
};
struct CrustaceanBackupUid {
	uint64_t part[2];
};
struct CrustaceanBackupTag {
	int8_t locality;
	uint16_t id;
};
struct CrustaceanEpoch {
	uint64_t epoch;
	int64_t begin, end;
	int32_t routerTags;
};
struct CrustaceanBackupStatus {
	uint64_t epoch;
	int64_t version;
	CrustaceanBackupTag tag;
	int32_t totalTags;
};
struct CrustaceanStartVisitor {
	void* context;
	void (*visit)(void* context, uint64_t epoch, CrustaceanBackupTag tag, int64_t start);
};
extern "C" {
void crustacean_backup_unfinished(CrustaceanBackupUid,
                                  CrustaceanItems<CrustaceanEpoch>,
                                  CrustaceanItems<CrustaceanBackupStatus>,
                                  CrustaceanStartVisitor);
uint64_t crustacean_backup_findings(DatabaseContext*,
                                    CrustaceanBackupUid,
                                    int32_t rowLimit,
                                    int32_t logging,
                                    CrustaceanCompletion);
}

inline CrustaceanBackupUid toCrustacean(UID id) {
	return { { id.first(), id.second() } };
}
inline CrustaceanBackupTag toCrustacean(Tag tag) {
	return { tag.locality, tag.id };
}
inline Tag toTag(CrustaceanBackupTag tag) {
	return Tag(tag.locality, tag.id);
}
template <class T>
CrustaceanItems<T> toCrustacean(const std::vector<T>& items) {
	return { items.data(), items.size() };
}
