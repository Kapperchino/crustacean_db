#include "CrustaceanWorkerIdentity.h"
#include "CrustaceanWorkerText.h"
#include "flow/IAsyncFile.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

enum class CrustaceanWorkerAccess : int32_t { Locked, LockedReplacement, ReadOnly, Replacement };
struct CrustaceanWorkerVersions {
	uint64_t newest, lastRun, lowestCompatible;
};

extern "C" {
uint64_t crustacean_worker_process_id(CrustaceanKey folder, CrustaceanCompletion);
uint64_t crustacean_worker_keep_cluster_id(CrustaceanKey folder,
                                           uint64_t protocol,
                                           uint64_t first,
                                           uint64_t second,
                                           CrustaceanCompletion);
void crustacean_worker_read_id(CrustaceanKey contents, uint64_t* id);
CrustaceanWorkerPriority crustacean_worker_read_priority(CrustaceanKey path, CrustaceanKey contents);
void crustacean_worker_write_priority(CrustaceanWorkerPriority, void* contents, CrustaceanWorkerNames);
uint64_t crustacean_worker_compatible(CrustaceanKey folder, uint64_t current, CrustaceanCompletion);
uint64_t crustacean_worker_record_version(CrustaceanKey folder,
                                          uint64_t writer,
                                          CrustaceanWorkerVersions,
                                          CrustaceanCompletion);
uint64_t crustacean_worker_check_version(CrustaceanKey folder,
                                         uint64_t first,
                                         uint64_t second,
                                         uint64_t current,
                                         uint64_t lowestCompatible,
                                         CrustaceanCompletion);
}

namespace {

const uint64_t* halvesOf(const Standalone<StringRef>& text) {
	return reinterpret_cast<const uint64_t*>(text.begin());
}

const int64_t LOCKED = IAsyncFile::OPEN_READWRITE | IAsyncFile::OPEN_LOCK;
const int64_t CREATED = IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_CREATE;

int64_t flagsFor(CrustaceanWorkerAccess access) {
	switch (access) {
	case CrustaceanWorkerAccess::Locked:
		return LOCKED;
	case CrustaceanWorkerAccess::LockedReplacement:
		return LOCKED | CREATED;
	case CrustaceanWorkerAccess::ReadOnly:
		return IAsyncFile::OPEN_READONLY;
	case CrustaceanWorkerAccess::Replacement:
		return IAsyncFile::OPEN_READWRITE | CREATED;
	}
	UNREACHABLE();
}

} // namespace

extern "C" {
CrustaceanOperation* crustacean_worker_open(CrustaceanKey folder, CrustaceanKey name, CrustaceanWorkerAccess access) {
	return crustaceanOpened(
	    IAsyncFileSystem::filesystem()->open(crustaceanWorkerPath(folder, name), flagsFor(access), 0600));
}
CrustaceanOperation* crustacean_worker_remove(CrustaceanKey folder, CrustaceanKey name) {
	return toOperation(IAsyncFileSystem::filesystem()->deleteFile(crustaceanWorkerPath(folder, name), true));
}
CrustaceanOperation* crustacean_worker_file_read(IAsyncFile* file, int64_t length) {
	Standalone<StringRef> contents = makeString(length);
	return toOperation(map(file->read(mutateString(contents), length, 0),
	                       [contents](int count) {
		                       return Standalone<StringRef>(contents.substr(0, count), contents.arena());
	                       }));
}
CrustaceanOperation* crustacean_worker_file_write(IAsyncFile* file, CrustaceanKey contents) {
	Standalone<StringRef> kept(toRef(contents));
	return toOperation(holdWhile(kept, file->write(kept.begin(), kept.size(), 0)));
}
void crustacean_worker_fresh_id(uint64_t* id) {
	UID fresh = deterministicRandom()->randomUniqueID();
	id[0] = fresh.first();
	id[1] = fresh.second();
}
void crustacean_worker_complain(CrustaceanKey folder, CrustaceanKey purpose, CrustaceanKey name) {
	fprintf(stderr,
	        "ERROR: error creating or opening %s file `%s'.\n",
	        crustaceanWorkerText(purpose).c_str(),
	        crustaceanWorkerPath(folder, name).c_str());
}
}

Future<UID> crustaceanWorkerProcessId(const std::string& folder) {
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_worker_process_id(crustaceanWorkerKey(folder), completion);
	           }),
	           [](const Standalone<StringRef>& id) { return UID(halvesOf(id)[0], halvesOf(id)[1]); });
}

Future<Void> crustaceanWorkerKeepClusterId(const std::string& folder, UID id) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_keep_cluster_id(
		    crustaceanWorkerKey(folder), currentProtocolVersion().versionWithFlags(), id.first(), id.second(), completion);
	});
}

UID crustaceanWorkerReadId(const std::string& contents) {
	uint64_t id[2];
	crustacean_worker_read_id(crustaceanWorkerKey(contents), id);
	return UID(id[0], id[1]);
}

CrustaceanWorkerPriority crustaceanWorkerReadPriority(const std::string& path, const std::string& contents) {
	return crustacean_worker_read_priority(crustaceanWorkerKey(path), crustaceanWorkerKey(contents));
}

std::string crustaceanWorkerWritePriority(const ClusterControllerPriorityInfo& priority) {
	std::string contents;
	crustacean_worker_write_priority(
	    { 1, priority.processClassFitness, priority.isExcluded, priority.dcFitness }, &contents, crustaceanWorkerName);
	return contents;
}

Future<SWVersion> crustaceanWorkerCompatible(const std::string& folder, ProtocolVersion current) {
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_worker_compatible(crustaceanWorkerKey(folder), current.version(), completion);
	           }),
	           [](const Standalone<StringRef>& versions) {
		           const uint64_t* each = halvesOf(versions);
		           return SWVersion(ProtocolVersion(each[0]), ProtocolVersion(each[1]), ProtocolVersion(each[2]));
	           });
}

Future<Void> crustaceanWorkerRecordVersion(const std::string& folder, SWVersion version) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_record_version(crustaceanWorkerKey(folder),
		                                        currentProtocolVersion().versionWithFlags(),
		                                        { version.newestProtocolVersion(),
		                                          version.lastRunProtocolVersion(),
		                                          version.lowestCompatibleProtocolVersion() },
		                                        completion);
	});
}

Future<Void> crustaceanWorkerCheckVersion(const std::string& folder, UID process) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_check_version(crustaceanWorkerKey(folder),
		                                       process.first(),
		                                       process.second(),
		                                       currentProtocolVersion().versionWithFlags(),
		                                       minCompatibleProtocolVersion.version(),
		                                       completion);
	});
}
