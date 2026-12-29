#pragma once
#include "CrustaceanFileBackup.h"
#include "fdbclient/BackupContainerFileSystem.h"

struct CrustaceanFolders;

struct CrustaceanShelfKnobs {
	int64_t longestLog, concurrentDeletions;
};
struct CrustaceanContainerReceiver {
	std::string* text;
	void (*receive)(std::string*, CrustaceanKey);
};
struct CrustaceanFileBlocks {
	int64_t fileBytes, blockBytes;
};
struct CrustaceanLogSpan {
	int64_t begin, end;
	int32_t partition, partitions;
};
struct CrustaceanContainerRank {
	int64_t values[3];
};

extern "C" {
int32_t crustacean_folders_admit(const CrustaceanFolders*, CrustaceanKey path);
void crustacean_folders_drop(CrustaceanFolders*);
uint64_t crustacean_container_store(BackupContainerFileSystem*,
                                    CrustaceanKey path,
                                    CrustaceanKey contents,
                                    CrustaceanCompletion);
uint64_t crustacean_container_describe(BackupContainerFileSystem*,
                                       int32_t deep,
                                       int64_t logsFrom,
                                       CrustaceanCompletion);
uint64_t crustacean_container_expire(BackupContainerFileSystem*,
                                     int64_t end,
                                     int64_t restorableFrom,
                                     int32_t forced,
                                     IBackupContainer::ExpireProgress*,
                                     CrustaceanCompletion);
uint64_t crustacean_container_find_restorable(BackupContainerFileSystem*,
                                              int64_t version,
                                              CrustaceanReignItems<CrustaceanSpan> ranges,
                                              int32_t logsOnly,
                                              int64_t begin,
                                              CrustaceanCompletion);
uint64_t crustacean_container_take_inventory(BackupContainerFileSystem*,
                                             int64_t begin,
                                             int64_t end,
                                             CrustaceanCompletion);
uint64_t crustacean_container_conclude(BackupContainerFileSystem*,
                                       CrustaceanReignItems<CrustaceanKey> names,
                                       CrustaceanReignItems<CrustaceanSpan> ranges,
                                       int64_t bytes,
                                       int32_t includesKeyMap,
                                       CrustaceanCompletion);
void crustacean_container_log_path(BackupContainerFileSystem*,
                                   int64_t begin,
                                   int64_t end,
                                   int32_t blockBytes,
                                   int32_t partition,
                                   int32_t partitions,
                                   CrustaceanContainerReceiver);
void crustacean_container_range_path(BackupContainerFileSystem*,
                                     int64_t snapshotBegin,
                                     int32_t files,
                                     int64_t version,
                                     int32_t blockBytes,
                                     CrustaceanContainerReceiver);
uint64_t crustacean_container_span(BackupContainerFileSystem*,
                                   CrustaceanKey path,
                                   CrustaceanFileBlocks,
                                   DatabaseContext*,
                                   CrustaceanCompletion);
int32_t crustacean_logs_reach(CrustaceanReignItems<CrustaceanLogSpan>, int64_t begin, int64_t end);
int64_t crustacean_logs_end(CrustaceanReignItems<CrustaceanLogSpan>, int64_t begin);
void crustacean_time_text(int64_t epochs, CrustaceanContainerReceiver);
int64_t crustacean_time_parse(CrustaceanKey text);
uint64_t crustacean_moment_version(int64_t epochs,
                                   DatabaseContext*,
                                   int64_t versionsPerSecond,
                                   CrustaceanCompletion);
uint64_t crustacean_moment_epochs(int64_t version,
                                  CrustaceanBackupTransaction*,
                                  int64_t versionsPerSecond,
                                  CrustaceanCompletion);
uint64_t crustacean_container_read_key(CrustaceanKey path, CrustaceanCompletion);
void crustacean_description_text(CrustaceanKey description, int64_t versionsPerSecond, CrustaceanContainerReceiver);
void crustacean_description_document(CrustaceanKey description, int64_t versionsPerSecond, CrustaceanContainerReceiver);
uint64_t crustacean_description_find_times(CrustaceanKey description,
                                           DatabaseContext*,
                                           int64_t versionsPerSecond,
                                           CrustaceanCompletion);
}

template <class Describe>
std::string crustaceanText(Describe describe) {
	std::string text;
	describe(CrustaceanContainerReceiver{ &text, [](std::string* text, CrustaceanKey received) { *text = toRef(received).toString(); } });
	return text;
}

std::vector<CrustaceanLogSpan> toLogSpans(const std::vector<LogFile>& logs);
BackupDescription toDescription(const Value& encoded, const Optional<std::string>& proxy);
Optional<RestorableFileSet> toRestorableSet(const Value& encoded);
BackupFileList toFileList(const Value& encoded);
KeyRange toKeyRange(const Value& encoded);
Value toValue(const BackupDescription&);
std::map<Version, int64_t> toVersionTimes(const Value& encoded);
