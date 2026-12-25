#include "CrustaceanWorkerStores.h"
#include "CrustaceanWorkerText.h"
#include "flow/Platform.h"

struct CrustaceanWorkerFound {
	CrustaceanWorkerComponent component;
	uint32_t engine;
	uint64_t id[2];
	CrustaceanKey file, queue;
	CrustaceanWorkerLogOptions options;
};

extern "C" {
void crustacean_worker_stores(CrustaceanKey folder, void* found, void (*add)(void*, CrustaceanWorkerFound));
void crustacean_worker_store_ids(CrustaceanKey folder,
                                 CrustaceanWorkerSelection,
                                 void* found,
                                 void (*add)(void*, uint64_t first, uint64_t second));
void crustacean_worker_store_file(CrustaceanWorkerComponent,
                                  uint32_t engine,
                                  uint64_t first,
                                  uint64_t second,
                                  void* name,
                                  CrustaceanWorkerNames);
void crustacean_worker_log_file(CrustaceanWorkerLogOptions,
                                uint32_t engine,
                                uint64_t first,
                                uint64_t second,
                                void* name,
                                CrustaceanWorkerNames);
void crustacean_worker_log_queue(CrustaceanWorkerLogOptions,
                                 uint64_t first,
                                 uint64_t second,
                                 void* name,
                                 CrustaceanWorkerNames);
uint32_t crustacean_worker_queue_version(CrustaceanWorkerLogOptions);
CrustaceanWorkerLogServer crustacean_worker_log_server(CrustaceanWorkerLogOptions);
}

namespace {

void addStore(void* stores, CrustaceanWorkerFound found) {
	static_cast<std::vector<CrustaceanWorkerStore>*>(stores)->push_back(
	    { found.component,
	      KeyValueStoreType::StoreType(found.engine),
	      UID(found.id[0], found.id[1]),
	      crustaceanWorkerText(found.file),
	      crustaceanWorkerText(found.queue),
	      TLogVersion::Version(found.options.version),
	      TLogSpillType::SpillType(found.options.spill) });
}

void addId(void* ids, uint64_t first, uint64_t second) {
	static_cast<std::vector<UID>*>(ids)->emplace_back(first, second);
}

uint32_t engineOf(KeyValueStoreType type) {
	return uint32_t(type.storeType());
}

void addNames(const std::vector<std::string>& found, void* names, CrustaceanWorkerNames add) {
	for (const auto& name : found) {
		add(names, crustaceanWorkerKey(name));
	}
}

} // namespace

extern "C" {
void crustacean_worker_files(CrustaceanKey folder, CrustaceanKey suffix, void* names, CrustaceanWorkerNames add) {
	addNames(platform::listFiles(crustaceanWorkerText(folder), crustaceanWorkerText(suffix)), names, add);
}
void crustacean_worker_directories(CrustaceanKey folder, void* names, CrustaceanWorkerNames add) {
	addNames(platform::listDirectories(crustaceanWorkerText(folder)), names, add);
}
int32_t crustacean_worker_holds(CrustaceanKey folder, CrustaceanKey name) {
	return fileExists(crustaceanWorkerPath(folder, name));
}
}

std::vector<CrustaceanWorkerStore> crustaceanWorkerStores(const std::string& folder) {
	std::vector<CrustaceanWorkerStore> stores;
	crustacean_worker_stores(crustaceanWorkerKey(folder), &stores, addStore);
	return stores;
}

std::vector<UID> crustaceanWorkerStoreIds(const std::string& folder, CrustaceanWorkerSelection selection) {
	std::vector<UID> ids;
	crustacean_worker_store_ids(crustaceanWorkerKey(folder), selection, &ids, addId);
	return ids;
}

std::string crustaceanWorkerStoreFile(CrustaceanWorkerComponent component, KeyValueStoreType type, UID id) {
	std::string name;
	crustacean_worker_store_file(component, engineOf(type), id.first(), id.second(), &name, crustaceanWorkerName);
	return name;
}

std::string crustaceanWorkerLogFile(CrustaceanWorkerLogOptions options, KeyValueStoreType type, UID id) {
	std::string name;
	crustacean_worker_log_file(options, engineOf(type), id.first(), id.second(), &name, crustaceanWorkerName);
	return name;
}

std::string crustaceanWorkerLogQueue(CrustaceanWorkerLogOptions options, UID id) {
	std::string name;
	crustacean_worker_log_queue(options, id.first(), id.second(), &name, crustaceanWorkerName);
	return name;
}

DiskQueueVersion crustaceanWorkerQueueVersion(CrustaceanWorkerLogOptions options) {
	return DiskQueueVersion(crustacean_worker_queue_version(options));
}

CrustaceanWorkerLogServer crustaceanWorkerLogServer(CrustaceanWorkerLogOptions options) {
	return crustacean_worker_log_server(options);
}
