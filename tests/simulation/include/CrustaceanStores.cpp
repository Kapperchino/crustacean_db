#include "fdbclient/S3BlobStore.h"
#include "CrustaceanStores.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BackupContainerLocalDirectory.h"
#include "fdbclient/ClientKnobs.h"
#include "fdbrpc/AsyncFileEncrypted.h"
#include "fdbrpc/AsyncFileReadAhead.actor.h"
#include "flow/IAsyncFile.h"
#include "flow/Platform.h"

struct CrustaceanStoreVault;
struct CrustaceanStoreUpload;
struct CrustaceanStoreAddress;

using CrustaceanPathFilter = std::function<bool(const std::string&)>;
using CrustaceanBlobKnobs = std::array<int32_t, 28>;

struct CrustaceanStoreKnobs {
	CrustaceanBlobKnobs defaults;
	int32_t signsFourth, allowsRelativePaths;
	CrustaceanKey encryption;
	size_t deletions;
};

struct CrustaceanReadCache {
	int32_t isEnabled, blockBytes, blocksAhead, reads, blocks;
};

struct CrustaceanStoreAddressView {
	CrustaceanKey host, service, region, resource, proxyHost, proxyService, key, secret, token;
	int32_t hasCredentials;
	CrustaceanBlobKnobs knobs;
};

struct CrustaceanSigning {
	CrustaceanKey verb, resource, region, key, secret;
	int64_t epochs;
};

enum class CrustaceanStoreTally : int32_t { Successful, Failed, New, Expired, Reused, FastRetry };

template <class Knobs>
static auto blobKnobs(Knobs& knobs) {
	return std::array{ &knobs.secure_connection,
		               &knobs.connect_tries,
		               &knobs.connect_timeout,
		               &knobs.max_connection_life,
		               &knobs.request_tries,
		               &knobs.request_timeout_min,
		               &knobs.requests_per_second,
		               &knobs.list_requests_per_second,
		               &knobs.write_requests_per_second,
		               &knobs.read_requests_per_second,
		               &knobs.delete_requests_per_second,
		               &knobs.concurrent_requests,
		               &knobs.multipart_max_part_size,
		               &knobs.multipart_min_part_size,
		               &knobs.concurrent_uploads,
		               &knobs.concurrent_lists,
		               &knobs.concurrent_reads_per_file,
		               &knobs.concurrent_writes_per_file,
		               &knobs.enable_read_cache,
		               &knobs.read_block_size,
		               &knobs.read_ahead_blocks,
		               &knobs.read_cache_blocks_per_file,
		               &knobs.max_send_bytes_per_second,
		               &knobs.max_recv_bytes_per_second,
		               &knobs.sdk_auth,
		               &knobs.global_connection_pool,
		               &knobs.max_delay_retryable_error,
		               &knobs.max_delay_connection_failed };
}

static Standalone<StringRef>* newText(const std::string& text) {
	return new Standalone<StringRef>(StringRef(text));
}

template <class T>
static T read(BinaryReader& reader) {
	T item;
	reader >> item;
	return item;
}

static std::string readName(BinaryReader& reader) {
	int32_t length = read<int32_t>(reader);
	return std::string(static_cast<const char*>(reader.readBytes(length)), length);
}

extern "C" {
CrustaceanOutcome crustacean_place_open(CrustaceanKey url,
                                        CrustaceanKey proxy,
                                        CrustaceanVaultPurpose purpose,
                                        const Optional<std::string>* keyFile);
uint64_t crustacean_place_demolish(BackupContainerFileSystem* shelf,
                                   CrustaceanKey path,
                                   int* deleted,
                                   CrustaceanCompletion);
uint64_t crustacean_place_list(CrustaceanKey url, CrustaceanKey proxy, CrustaceanCompletion);
void crustacean_vault_drop(CrustaceanStoreVault*);
uint64_t crustacean_vault_create(const CrustaceanStoreVault*, BackupContainerFileSystem* shelf, CrustaceanCompletion);
uint64_t crustacean_vault_exists(const CrustaceanStoreVault*, CrustaceanCompletion);
uint64_t crustacean_vault_list(const CrustaceanStoreVault*,
                               CrustaceanKey folder,
                               CrustaceanPathFilter* filter,
                               CrustaceanCompletion);
uint64_t crustacean_vault_store(const CrustaceanStoreVault*,
                                CrustaceanKey path,
                                CrustaceanKey contents,
                                CrustaceanCompletion);
uint64_t crustacean_vault_delete(const CrustaceanStoreVault*, CrustaceanKey path, CrustaceanCompletion);
uint64_t crustacean_vault_demolish(const CrustaceanStoreVault*, CrustaceanKey url, int* deleted, CrustaceanCompletion);
uint64_t crustacean_vault_read(const CrustaceanStoreVault*,
                               CrustaceanKey path,
                               int64_t offset,
                               int64_t bytes,
                               CrustaceanCompletion);
uint64_t crustacean_vault_bytes(const CrustaceanStoreVault*, CrustaceanKey path, CrustaceanCompletion);
CrustaceanReadCache crustacean_vault_read_cache(const CrustaceanStoreVault*);
CrustaceanStoreUpload* crustacean_upload_start(const CrustaceanStoreVault*, CrustaceanKey path);
void crustacean_upload_drop(CrustaceanStoreUpload*);
int64_t crustacean_upload_bytes(const CrustaceanStoreUpload*);
uint64_t crustacean_upload_write(const CrustaceanStoreUpload*,
                                 CrustaceanKey contents,
                                 int64_t offset,
                                 CrustaceanCompletion);
uint64_t crustacean_upload_finish(const CrustaceanStoreUpload*, CrustaceanCompletion);
CrustaceanOutcome crustacean_store_address_read(CrustaceanKey url,
                                          CrustaceanKey proxy,
                                          void (*refuse)(void*, CrustaceanKey),
                                          void* context);
CrustaceanStoreAddressView crustacean_store_address_view(const CrustaceanStoreAddress*);
void crustacean_store_address_drop(CrustaceanStoreAddress*);
void crustacean_sign_fourth(CrustaceanSigning,
                            CrustaceanItems<CrustaceanKey> headers,
                            void (*set)(void*, CrustaceanKey, CrustaceanKey),
                            void* context);
size_t crustacean_pools_count();
size_t crustacean_pools_connections();
}

namespace {

struct Vault : ReferenceCounted<Vault>, NonCopyable {
	explicit Vault(CrustaceanStoreVault* vault) : handle(vault) {}
	~Vault() { crustacean_vault_drop(handle); }

	CrustaceanStoreVault* const handle;
};

class StoreFile : public IAsyncFile {
public:
	explicit StoreFile(const std::string& name) : name(name) {}
	Future<Void> readZeroCopy(void** data, int* length, int64_t offset) override {
		TraceEvent(SevError, "ReadZeroCopyNotSupported").detail("FileType", "S3BlobStore");
		return platform_error();
	}
	void releaseZeroCopy(void* data, int length, int64_t offset) override {}
	int64_t debugFD() const override { return -1; }
	std::string getFilename() const override { return name; }

private:
	const std::string name;
};

class StoredObject final : public StoreFile, public ReferenceCounted<StoredObject> {
public:
	StoredObject(Reference<Vault> vault, const std::string& path) : StoreFile(path), vault(vault), path(path) {}
	void addref() override { ReferenceCounted<StoredObject>::addref(); }
	void delref() override { ReferenceCounted<StoredObject>::delref(); }

	Future<int> read(void* data, int length, int64_t offset) override {
		return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			           return crustacean_vault_read(vault->handle, textOf(path), offset, length, completion);
		           }),
		           [data](const Standalone<StringRef>& contents) {
			           memcpy(data, contents.begin(), contents.size());
			           return contents.size();
		           });
	}
	Future<Void> write(void const* data, int length, int64_t offset) override { throw file_not_writable(); }
	Future<Void> truncate(int64_t size) override { throw file_not_writable(); }
	Future<Void> sync() override { return Void(); }
	Future<Void> flush() override { return Void(); }
	Future<int64_t> size() const override {
		if (!bytes.isValid()) {
			bytes = CrustaceanActor<int64_t>::run([&](CrustaceanCompletion completion) {
				return crustacean_vault_bytes(vault->handle, textOf(path), completion);
			});
		}
		return bytes;
	}

private:
	const Reference<Vault> vault;
	const std::string path;
	mutable Future<int64_t> bytes;
};

class UploadedObject final : public StoreFile, public ReferenceCounted<UploadedObject> {
public:
	UploadedObject(const Reference<Vault>& vault, const std::string& path)
	  : StoreFile(path), upload(crustacean_upload_start(vault->handle, textOf(path))) {}
	~UploadedObject() override { crustacean_upload_drop(upload); }
	void addref() override { ReferenceCounted<UploadedObject>::addref(); }
	void delref() override { ReferenceCounted<UploadedObject>::delref(); }

	Future<int> read(void* data, int length, int64_t offset) override { throw file_not_readable(); }
	Future<Void> write(void const* data, int length, int64_t offset) override {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_upload_write(
			    upload, { static_cast<const uint8_t*>(data), size_t(length) }, offset, completion);
		});
	}
	Future<Void> truncate(int64_t size) override {
		return size == crustacean_upload_bytes(upload) ? Future<Void>(Void()) : Future<Void>(non_sequential_op());
	}
	Future<Void> sync() override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_upload_finish(upload, completion); });
	}
	Future<Void> flush() override { return Void(); }
	Future<int64_t> size() const override { return crustacean_upload_bytes(upload); }

private:
	CrustaceanStoreUpload* const upload;
};

class StoredBackupFile final : public IBackupFile, ReferenceCounted<StoredBackupFile> {
public:
	StoredBackupFile(const std::string& name, Reference<IAsyncFile> file) : IBackupFile(name), file(file) {}
	Future<Void> append(const void* data, int length) override {
		return file->write(data, length, std::exchange(written, written + length));
	}
	Future<Void> finish() override {
		return map(file->sync(), [self = Reference<StoredBackupFile>::addRef(this)](Void) {
			self->file.clear();
			return Void();
		});
	}
	int64_t size() const override { return written; }
	void addref() override { ReferenceCounted<StoredBackupFile>::addref(); }
	void delref() override { ReferenceCounted<StoredBackupFile>::delref(); }

private:
	Reference<IAsyncFile> file;
	int64_t written = 0;
};

class StoreShelf final : public BackupContainerFileSystem, ReferenceCounted<StoreShelf> {
public:
	StoreShelf(CrustaceanStoreVault* handle, const Optional<std::string>& keyFile) : vault(new Vault(handle)) {
		setEncryptionKey(keyFile);
	}
	void addref() override { ReferenceCounted<StoreShelf>::addref(); }
	void delref() override { ReferenceCounted<StoreShelf>::delref(); }

	Future<Void> settled() const { return usesEncryption() ? encryptionSetupComplete() : Void(); }

	Future<Void> create() override {
		return run<Void>([&](auto completion) { return crustacean_vault_create(vault->handle, this, completion); });
	}
	Future<bool> exists() override {
		return run<bool>([&](auto completion) { return crustacean_vault_exists(vault->handle, completion); });
	}
	Future<Reference<IAsyncFile>> readFile(const std::string& path) override {
		Reference<IAsyncFile> file = makeReference<StoredObject>(vault, path);
		if (usesEncryption()) {
			file = makeReference<AsyncFileEncrypted>(file, AsyncFileEncrypted::Mode::READ_ONLY);
		}
		const CrustaceanReadCache cache = crustacean_vault_read_cache(vault->handle);
		if (cache.isEnabled) {
			file = makeReference<AsyncFileReadAheadCache>(
			    file, cache.blockBytes, cache.blocksAhead, cache.reads, cache.blocks);
		}
		return file;
	}
	Future<Reference<IBackupFile>> writeFile(const std::string& path) override {
		Reference<IAsyncFile> file = makeReference<UploadedObject>(vault, path);
		if (usesEncryption()) {
			file = makeReference<AsyncFileEncrypted>(file, AsyncFileEncrypted::Mode::APPEND_ONLY);
		}
		return Reference<IBackupFile>(makeReference<StoredBackupFile>(path, file));
	}
	Future<Void> writeEntireFile(const std::string& path, const std::string& contents) override {
		return run<Void>([&](auto completion) {
			return crustacean_vault_store(vault->handle, textOf(path), textOf(contents), completion);
		});
	}
	Future<Void> deleteFile(const std::string& path) override {
		return run<Void>(
		    [&](auto completion) { return crustacean_vault_delete(vault->handle, textOf(path), completion); });
	}
	Future<FilesAndSizesT> listFiles(const std::string& path, CrustaceanPathFilter filter) override {
		return map(run<Standalone<StringRef>>([&](auto completion) {
			           auto* kept = filter ? new CrustaceanPathFilter(filter) : nullptr;
			           return crustacean_vault_list(vault->handle, textOf(path), kept, completion);
		           }),
		           [](const Standalone<StringRef>& encoded) {
			           BinaryReader reader(encoded, Unversioned());
			           FilesAndSizesT files(read<int32_t>(reader));
			           for (auto& [name, bytes] : files) {
				           name = readName(reader);
				           bytes = read<int64_t>(reader);
			           }
			           return files;
		           });
	}
	Future<Void> deleteContainer(int* deleted) override {
		return run<Void>([&](auto completion) {
			return crustacean_vault_demolish(vault->handle, textOf(getURL()), deleted, completion);
		});
	}

private:
	template <class T, class Start>
	static Future<T> run(Start start) {
		return CrustaceanActor<T>::run(start);
	}

	const Reference<Vault> vault;
};

} // namespace

extern "C" {
CrustaceanStoreKnobs crustacean_store_knobs() {
	const S3BlobStoreEndpoint::BlobKnobs given;
	CrustaceanStoreKnobs knobs{ {},
		                        CLIENT_KNOBS->HTTP_REQUEST_AWS_V4_HEADER,
		                        CLIENT_KNOBS->BACKUP_CONTAINER_LOCAL_ALLOW_RELATIVE_PATH,
		                        textOf(CLIENT_KNOBS->BLOBSTORE_ENCRYPTION_TYPE),
		                        size_t(CLIENT_KNOBS->BLOBSTORE_CONCURRENT_REQUESTS) };
	const auto members = blobKnobs(given);
	std::transform(members.begin(), members.end(), knobs.defaults.begin(), [](const int* knob) { return *knob; });
	return knobs;
}
void crustacean_store_begin_statistics() {
	auto& statistics = S3BlobStoreEndpoint::blobStats;
	if (!statistics && CLIENT_KNOBS->BLOBSTORE_ENABLE_LOGGING) {
		statistics = std::make_unique<S3BlobStoreEndpoint::BlobStats>();
		specialCounter(statistics->cc, "GlobalConnectionPoolCount", crustacean_pools_count);
		specialCounter(statistics->cc, "GlobalConnectionPoolSize", crustacean_pools_connections);
		S3BlobStoreEndpoint::statsLogger = statistics->cc.traceCounters("BlobStoreMetrics",
		                                                                statistics->id,
		                                                                CLIENT_KNOBS->BLOBSTORE_STATS_LOGGING_INTERVAL,
		                                                                "BlobStoreMetrics");
	}
}
void crustacean_store_count(CrustaceanStoreTally tally) {
	auto& statistics = S3BlobStoreEndpoint::blobStats;
	if (statistics) {
		Counter* counters[] = { &statistics->requestsSuccessful, &statistics->requestsFailed,
			                    &statistics->newConnections,     &statistics->expiredConnections,
			                    &statistics->reusedConnections,  &statistics->fastRetries };
		++*counters[int32_t(tally)];
	}
}
void crustacean_store_measure(double seconds) {
	if (S3BlobStoreEndpoint::blobStats) {
		S3BlobStoreEndpoint::blobStats->requestLatency.addMeasurement(seconds);
	}
}
int32_t crustacean_store_credentials(CrustaceanCollector<CrustaceanKey> paths) {
	auto* files = static_cast<std::vector<std::string>*>(g_network->global(INetwork::enBlobCredentialFiles));
	if (files) {
		for (const std::string& file : *files) {
			paths(textOf(file));
		}
	}
	return files != nullptr;
}
CrustaceanOperation* crustacean_store_open_file(CrustaceanKey path) {
	return toOperation(guarded([&] {
		return IAsyncFileSystem::filesystem()->open(
		    toRef(path).toString(),
		    IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED,
		    0);
	}));
}
CrustaceanOperation* crustacean_store_read_file(IAsyncFile* raw, int64_t bytes) {
	return toOperation(guarded([&] {
		auto file = Reference<IAsyncFile>::addRef(raw);
		Standalone<StringRef> contents = makeString(bytes);
		return map(file->read(mutateString(contents), bytes, 0), [file, contents](int length) {
			ASSERT(length == contents.size());
			return contents;
		});
	}));
}
int32_t crustacean_filter_admits(const CrustaceanPathFilter* filter, CrustaceanKey path) {
	return (*filter)(toRef(path).toString());
}
void crustacean_filter_drop(CrustaceanPathFilter* filter) {
	delete filter;
}
CrustaceanOperation* crustacean_vault_settle(BackupContainerFileSystem* shelf) {
	return toOperation(guarded([&] { return static_cast<StoreShelf*>(shelf)->settled(); }));
}
CrustaceanOutcome crustacean_place_absolute(CrustaceanKey path) {
	return attempted([&] { return newText(abspath(toRef(path).toString())); });
}
int32_t crustacean_place_erase(CrustaceanKey path) {
	return platform::eraseDirectoryRecursive(toRef(path).toString());
}
void crustacean_place_folders(CrustaceanKey path, CrustaceanCollector<CrustaceanKey> folders) {
	for (const std::string& folder : platform::listDirectories(toRef(path).toString())) {
		folders(textOf(folder));
	}
}
Standalone<StringRef>* crustacean_place_proxy() {
	return fileBackupAgentProxy.present() ? newText(fileBackupAgentProxy.get()) : nullptr;
}
Standalone<StringRef>* crustacean_place_refusal() {
	return newText(IBackupContainer::lastOpenError);
}
void crustacean_place_refuse(CrustaceanKey explanation) {
	IBackupContainer::lastOpenError = toRef(explanation).toString();
}
BackupContainerFileSystem* crustacean_place_folder(CrustaceanKey path, const Optional<std::string>* keyFile) {
	return makeReference<BackupContainerLocalDirectory>(toRef(path).toString(), *keyFile).extractPtr();
}
BackupContainerFileSystem* crustacean_place_vault(CrustaceanStoreVault* vault, const Optional<std::string>* keyFile) {
	return makeReference<StoreShelf>(vault, *keyFile).extractPtr();
}
}

Reference<BackupContainerFileSystem> crustaceanOpenPlace(const std::string& url,
                                                         const Optional<std::string>& proxy,
                                                         const Optional<std::string>& keyFile,
                                                         CrustaceanVaultPurpose purpose) {
	const CrustaceanOutcome opened = crustacean_place_open(textOf(url), labelOf(proxy), purpose, &keyFile);
	demand(opened);
	return Reference<BackupContainerFileSystem>(reinterpret_cast<BackupContainerFileSystem*>(opened.value));
}

Future<Void> crustaceanDemolishPlace(BackupContainerFileSystem* shelf, const std::string& path, int* deleted) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_place_demolish(shelf, textOf(path), deleted, completion);
	});
}

Future<std::vector<std::string>> crustaceanListPlaces(const std::string& url, const Optional<std::string>& proxy) {
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_place_list(textOf(url), labelOf(proxy), completion);
	           }),
	           [](const Standalone<StringRef>& encoded) {
		           BinaryReader reader(encoded, Unversioned());
		           std::vector<std::string> places(read<int32_t>(reader));
		           for (std::string& place : places) {
			           place = readName(reader);
		           }
		           return places;
	           });
}

Reference<S3BlobStoreEndpoint> S3BlobStoreEndpoint::fromString(const std::string& url,
                                                               const Optional<std::string>& proxy,
                                                               std::string* resourceFromURL,
                                                               std::string* error,
                                                               ParametersT* ignored_parameters) {
	std::string refusal;
	const CrustaceanOutcome located = crustacean_store_address_read(
	    textOf(url),
	    labelOf(proxy),
	    [](void* refusal, CrustaceanKey text) { *static_cast<std::string*>(refusal) = toRef(text).toString(); },
	    &refusal);
	if (error != nullptr && !refusal.empty()) {
		*error = refusal;
	}
	demand(located);
	std::unique_ptr<CrustaceanStoreAddress, decltype(&crustacean_store_address_drop)> address(
	    reinterpret_cast<CrustaceanStoreAddress*>(located.value), crustacean_store_address_drop);
	const CrustaceanStoreAddressView view = crustacean_store_address_view(address.get());
	const auto text = [](CrustaceanKey key) { return toRef(key).toString(); };
	const auto optional = [&](CrustaceanKey key) {
		return key.first ? Optional<std::string>(text(key)) : Optional<std::string>();
	};
	BlobKnobs knobs;
	const auto members = blobKnobs(knobs);
	for (size_t i = 0; i < members.size(); i++) {
		*members[i] = view.knobs[i];
	}
	if (resourceFromURL != nullptr) {
		*resourceFromURL = text(view.resource);
	}
	return makeReference<S3BlobStoreEndpoint>(
	    text(view.host),
	    text(view.service),
	    text(view.region),
	    optional(view.proxyHost),
	    optional(view.proxyService),
	    view.hasCredentials ? Optional<Credentials>(Credentials{ text(view.key), text(view.secret), text(view.token) })
	                        : Optional<Credentials>(),
	    knobs);
}

void S3BlobStoreEndpoint::setV4AuthHeaders(std::string const& verb,
                                           std::string const& resource,
                                           HTTP::Headers& headers,
                                           std::string date,
                                           std::string datestamp) {
	tm moment = {};
	strptime(date.c_str(), "%Y%m%dT%H%M%SZ", &moment);
	const std::vector<CrustaceanKey> pairs = pairsOf(headers);
	HTTP::Headers signedHeaders;
	crustacean_sign_fourth({ textOf(verb),
	                         textOf(resource),
	                         textOf(region),
	                         textOf(credentials.get().key),
	                         textOf(credentials.get().secret),
	                         timegm(&moment) },
	                       { pairs.data(), pairs.size() },
	                       [](void* headers, CrustaceanKey name, CrustaceanKey value) {
		                       (*static_cast<HTTP::Headers*>(headers))[toRef(name).toString()] = toRef(value).toString();
	                       },
	                       &signedHeaders);
	headers = signedHeaders;
}
