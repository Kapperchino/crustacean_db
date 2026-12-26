#include "CrustaceanContainer.h"
#include "CrustaceanAttempt.h"
#include "CrustaceanDatabase.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/ClientKnobs.h"
#include "fdbclient/DatabaseContext.h"
#include <algorithm>
#include <numeric>

namespace {
std::string readText(BinaryReader& reader) {
	int32_t length;
	reader >> length;
	return std::string(static_cast<const char*>(reader.readBytes(length)), length);
}

template <class T>
T readNumber(BinaryReader& reader) {
	T number;
	reader >> number;
	return number;
}

Optional<Version> readVersion(BinaryReader& reader) {
	return readNumber<int32_t>(reader) ? Optional<Version>(readNumber<Version>(reader)) : Optional<Version>();
}

LogFile readLog(BinaryReader& reader) {
	LogFile file;
	file.beginVersion = readNumber<Version>(reader);
	file.endVersion = readNumber<Version>(reader);
	file.blockSize = readNumber<uint32_t>(reader);
	file.fileName = readText(reader);
	file.fileSize = readNumber<int64_t>(reader);
	file.tagId = readNumber<int32_t>(reader);
	file.totalTags = readNumber<int32_t>(reader);
	return file;
}

RangeFile readRange(BinaryReader& reader) {
	RangeFile file;
	file.version = readNumber<Version>(reader);
	file.blockSize = readNumber<uint32_t>(reader);
	file.fileName = readText(reader);
	file.fileSize = readNumber<int64_t>(reader);
	return file;
}

KeyspaceSnapshotFile readSnapshot(BinaryReader& reader) {
	constexpr int32_t UNKNOWN = 2;
	KeyspaceSnapshotFile file;
	file.beginVersion = readNumber<Version>(reader);
	file.endVersion = readNumber<Version>(reader);
	file.fileName = readText(reader);
	file.totalSize = readNumber<int64_t>(reader);
	int32_t restorable = readNumber<int32_t>(reader);
	file.restorable = restorable == UNKNOWN ? Optional<bool>() : Optional<bool>(restorable != 0);
	return file;
}

template <class Read>
auto readEach(BinaryReader& reader, Read read) {
	std::vector<decltype(read(reader))> items(readNumber<int32_t>(reader));
	std::generate(items.begin(), items.end(), [&] { return read(reader); });
	return items;
}

void writeText(BinaryWriter& writer, const std::string& text) {
	writer << int32_t(text.size());
	writer.serializeBytes(StringRef(text));
}

void writeVersion(BinaryWriter& writer, const Optional<Version>& version) {
	writer << int32_t(version.present());
	if (version.present()) {
		writer << version.get();
	}
}

void writeSnapshot(BinaryWriter& writer, const KeyspaceSnapshotFile& file) {
	constexpr int32_t UNKNOWN = 2;
	writer << file.beginVersion << file.endVersion;
	writeText(writer, file.fileName);
	writer << file.totalSize << (file.restorable.present() ? int32_t(file.restorable.get()) : UNKNOWN);
}

Value encodedFiles(const BackupContainerFileSystem::FilesAndSizesT& files) {
	BinaryWriter writer(Unversioned());
	for (const auto& [path, bytes] : files) {
		writeText(writer, path);
		writer << bytes;
	}
	return writer.toValue();
}

std::string textOf(CrustaceanKey key) {
	return toRef(key).toString();
}
} // namespace

BackupDescription toDescription(const Value& encoded, const Optional<std::string>& proxy) {
	BinaryReader reader(encoded, Unversioned());
	BackupDescription description;
	description.url = readText(reader);
	description.proxy = proxy;
	description.snapshots = readEach(reader, readSnapshot);
	description.snapshotBytes = readNumber<int64_t>(reader);
	for (Optional<Version>* version : { &description.expiredEndVersion,
	                                    &description.unreliableEndVersion,
	                                    &description.minLogBegin,
	                                    &description.maxLogEnd,
	                                    &description.contiguousLogEnd,
	                                    &description.maxRestorableVersion,
	                                    &description.minRestorableVersion }) {
		*version = readVersion(reader);
	}
	description.partitioned = readNumber<int32_t>(reader);
	return description;
}

Optional<RestorableFileSet> toRestorableSet(const Value& encoded) {
	if (encoded.empty()) {
		return {};
	}
	BinaryReader reader(encoded, Unversioned());
	RestorableFileSet set;
	set.targetVersion = readNumber<Version>(reader);
	set.logs = readEach(reader, readLog);
	set.ranges = readEach(reader, readRange);
	for (const auto& [name, range] : readEach(reader, [](BinaryReader& reader) {
		     std::string name = readText(reader), begin = readText(reader), end = readText(reader);
		     return std::make_pair(name, KeyRange(KeyRangeRef(StringRef(begin), StringRef(end))));
	     })) {
		set.keyRanges[name] = range;
	}
	set.continuousBeginVersion = readNumber<Version>(reader);
	set.continuousEndVersion = readNumber<Version>(reader);
	for (const KeyspaceSnapshotFile& snapshot : readEach(reader, readSnapshot)) {
		set.snapshot = snapshot;
	}
	return set;
}

BackupFileList toFileList(const Value& encoded) {
	BinaryReader reader(encoded, Unversioned());
	BackupFileList list;
	list.ranges = readEach(reader, readRange);
	list.logs = readEach(reader, readLog);
	list.snapshots = readEach(reader, readSnapshot);
	return list;
}

Value toValue(const BackupDescription& description) {
	BinaryWriter writer(Unversioned());
	writeText(writer, description.url);
	writer << int32_t(description.snapshots.size());
	for (const KeyspaceSnapshotFile& snapshot : description.snapshots) {
		writeSnapshot(writer, snapshot);
	}
	writer << description.snapshotBytes;
	for (const Optional<Version>& version : { description.expiredEndVersion,
	                                          description.unreliableEndVersion,
	                                          description.minLogBegin,
	                                          description.maxLogEnd,
	                                          description.contiguousLogEnd,
	                                          description.maxRestorableVersion,
	                                          description.minRestorableVersion }) {
		writeVersion(writer, version);
	}
	writer << int32_t(description.partitioned);
	writeText(writer, description.extendedDetail);
	writer << int32_t(description.versionTimeMap.size());
	for (const auto& [version, epochs] : description.versionTimeMap) {
		writer << version << epochs;
	}
	return writer.toValue();
}

std::map<Version, int64_t> toVersionTimes(const Value& encoded) {
	BinaryReader reader(encoded, Unversioned());
	std::map<Version, int64_t> times;
	for (const auto& [version, epochs] : readEach(reader, [](BinaryReader& reader) {
		     Version version = readNumber<Version>(reader);
		     return std::make_pair(version, readNumber<int64_t>(reader));
	     })) {
		times[version] = epochs;
	}
	return times;
}

KeyRange toKeyRange(const Value& encoded) {
	BinaryReader reader(encoded, Unversioned());
	std::string begin = readText(reader), end = readText(reader);
	return KeyRange(KeyRangeRef(StringRef(begin), StringRef(end)));
}

extern "C" {
void crustacean_shelf_retain(BackupContainerFileSystem* container) {
	container->addref();
}
void crustacean_shelf_release(BackupContainerFileSystem* container) {
	container->delref();
}
CrustaceanShelfKnobs crustacean_shelf_knobs() {
	return { int64_t(CLIENT_KNOBS->BACKUP_MAX_LOG_RANGES) * CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE,
		     CLIENT_KNOBS->BACKUP_CONCURRENT_DELETES };
}
Standalone<StringRef>* crustacean_shelf_url(BackupContainerFileSystem* container) {
	return new Standalone<StringRef>(StringRef(container->getURL()));
}
CrustaceanOperation* crustacean_shelf_find(BackupContainerFileSystem* container) {
	return toOperation(guarded([&] { return map(container->exists(), [](bool exists) { return int64_t(exists); }); }));
}
CrustaceanOperation* crustacean_shelf_list(BackupContainerFileSystem* container,
                                           CrustaceanKey folder,
                                           CrustaceanFolders* folders) {
	std::shared_ptr<CrustaceanFolders> shared(folders, [](CrustaceanFolders* folders) {
		if (folders) {
			crustacean_folders_drop(folders);
		}
	});
	std::function<bool(const std::string&)> filter;
	if (folders) {
		filter = [shared](const std::string& path) {
			return crustacean_folders_admit(shared.get(), toCrustacean(StringRef(path))) != 0;
		};
	}
	return toOperation(guarded([&] { 
		return map(container->listFiles(textOf(folder), filter),
		           [](const BackupContainerFileSystem::FilesAndSizesT& files) { return encodedFiles(files); });
	 }));
}
CrustaceanOperation* crustacean_shelf_open(BackupContainerFileSystem* container, CrustaceanKey path) {
	return toOperation(guarded([&] { 
		return map(container->readFile(textOf(path)), [](const Reference<IAsyncFile>& file) {
			return reinterpret_cast<int64_t>(new CrustaceanReading{ file });
		});
	}));
}
CrustaceanOperation* crustacean_shelf_create(BackupContainerFileSystem* container, CrustaceanKey path) {
	return toOperation(guarded([&] {
		return map(container->writeFile(textOf(path)), [](const Reference<IBackupFile>& file) {
			return reinterpret_cast<int64_t>(new Reference<IBackupFile>(file));
		});
	}));
}
CrustaceanOperation* crustacean_shelf_store(BackupContainerFileSystem* container,
                                            CrustaceanKey path,
                                            CrustaceanKey contents) {
	return toOperation(guarded([&] { return container->writeEntireFile(textOf(path), textOf(contents)); }));
}
CrustaceanOperation* crustacean_shelf_delete(BackupContainerFileSystem* container, CrustaceanKey path) {
	return toOperation(guarded([&] { return container->deleteFile(textOf(path)); }));
}
void crustacean_shelf_order(CrustaceanReignItems<CrustaceanContainerRank> ranks, size_t* order) {
	std::iota(order, order + ranks.count, size_t(0));
	std::sort(order, order + ranks.count, [&](size_t left, size_t right) {
		const auto &a = ranks.first[left].values, &b = ranks.first[right].values;
		return std::lexicographical_compare(std::begin(a), std::end(a), std::begin(b), std::end(b));
	});
}
CrustaceanOperation* crustacean_reading_size(CrustaceanReading* reading) {
	return toOperation(guarded([&] { return reading->file->size(); }));
}
Standalone<StringRef>* crustacean_reading_name(CrustaceanReading* reading) {
	return new Standalone<StringRef>(StringRef(reading->file->getFilename()));
}
CrustaceanOperation* crustacean_reading_read(CrustaceanReading* reading, int64_t offset, int64_t bytes) {
	return toOperation(guarded([&] {
		Standalone<StringRef> contents = makeString(bytes);
		return map(holdWhile(contents, uncancellable(holdWhile(contents, reading->file->read(mutateString(contents), bytes, offset)))),
		           [=](int read) { return Standalone<StringRef>(contents.substr(0, read), contents.arena()); });
	}));
}
CrustaceanOperation* crustacean_reading_rows(CrustaceanReading* reading,
                                             int64_t offset,
                                             int64_t bytes,
                                             DatabaseContext* database) {
	return toOperation(guarded([&] {
		Database cx(Reference<DatabaseContext>::addRef(database));
		return map(fileBackup::decodeRangeFileBlock(reading->file, offset, bytes, cx),
		           [](const Standalone<VectorRef<KeyValueRef>>& rows) {
			           return RangeResult(RangeResultRef(rows, false), rows.arena());
		           });
	}));
}
void crustacean_container_drop(BackupContainerReference* container) {
	delete container;
}
void crustacean_backup_file_drop(BackupFileReference* file) {
	delete file;
}
Standalone<StringRef>* crustacean_backup_file_name(const BackupFileReference* file) {
	return new Standalone<StringRef>((*file)->getFileName());
}
int64_t crustacean_backup_file_size(const BackupFileReference* file) {
	return (*file)->size();
}
CrustaceanOperation* crustacean_backup_file_append(const BackupFileReference* file, CrustaceanKey contents) {
	return toOperation(guarded([&] { return (*file)->append(contents.first, contents.count); }));
}
CrustaceanOperation* crustacean_backup_file_finish(const BackupFileReference* file) {
	return toOperation(guarded([&] { return (*file)->finish(); }));
}
void crustacean_reading_drop(CrustaceanReading* reading) {
	delete reading;
}
void crustacean_expiry_enter(IBackupContainer::ExpireProgress* progress,
                             CrustaceanKey step,
                             int32_t counted,
                             int64_t files) {
	progress->step = textOf(step);
	if (counted) {
		progress->total = files;
		progress->done = files ? 0 : progress->done;
	}
}
void crustacean_expiry_advance(IBackupContainer::ExpireProgress* progress) {
	++progress->done;
}
}

std::vector<CrustaceanLogSpan> toLogSpans(const std::vector<LogFile>& logs) {
	std::vector<CrustaceanLogSpan> spans;
	for (const LogFile& log : logs) {
		spans.push_back({ log.beginVersion, log.endVersion, log.tagId, log.totalTags });
	}
	return spans;
}
