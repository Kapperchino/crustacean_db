#include "CrustaceanLibraries.h"

extern "C" {
CrustaceanOutcome crustacean_library_load(CrustaceanKey path,
                                          int32_t isRemoved,
                                          int32_t apiVersion,
                                          void** functions,
                                          size_t capacity);
CrustaceanOutcome crustacean_library_copies(CrustaceanKey path,
                                            int32_t threads,
                                            CrustaceanKey folder,
                                            CrustaceanCollector<CrustaceanKey>);
CrustaceanOutcome crustacean_library_release(CrustaceanKey text,
                                             uint64_t* protocol,
                                             int32_t* isSupported,
                                             CrustaceanCollector<CrustaceanKey> name);
void crustacean_library_thread_name(CrustaceanKey release, int32_t thread, CrustaceanCollector<CrustaceanKey>);
void crustacean_library_trace_identifier(CrustaceanKey release,
                                         CrustaceanKey base,
                                         int32_t thread,
                                         CrustaceanCollector<CrustaceanKey>);
}

namespace {

CrustaceanKey textOf(const std::string& text) {
	return toCrustacean(StringRef(text));
}

CrustaceanCollector<CrustaceanKey> into(std::vector<std::string>& texts) {
	return { &texts, [](void* texts, CrustaceanKey text) {
		        static_cast<std::vector<std::string>*>(texts)->push_back(toRef(text).toString());
	        } };
}

template <class Tell>
std::string told(Tell tell) {
	std::vector<std::string> texts;
	tell(into(texts));
	return texts.at(0);
}

} // namespace

void crustaceanLoadFunctions(FdbCApi* api, const std::string& path, bool isRemoved, int apiVersion) {
	void** const first = reinterpret_cast<void**>(&api->selectApiVersion);
	void** const last = reinterpret_cast<void**>(&api->futureGetCluster);
	demand(crustacean_library_load(textOf(path), isRemoved, apiVersion, first, last - first + 1));
}

std::vector<std::string> crustaceanLibraryCopies(const std::string& path, int threads, const std::string& folder) {
	std::vector<std::string> copies;
	demand(crustacean_library_copies(textOf(path), threads, textOf(folder), into(copies)));
	return copies;
}

CrustaceanClientRelease crustaceanRelease(const std::string& text) {
	uint64_t protocol;
	int32_t isSupported;
	std::string name = told([&](CrustaceanCollector<CrustaceanKey> name) {
		demand(crustacean_library_release(textOf(text), &protocol, &isSupported, name));
	});
	return { protocol, isSupported != 0, name };
}

std::string crustaceanThreadName(const std::string& release, int thread) {
	return told([&](CrustaceanCollector<CrustaceanKey> name) {
		crustacean_library_thread_name(textOf(release), thread, name);
	});
}

std::string crustaceanTraceIdentifier(const std::string& release, const std::string& base, int thread) {
	return told([&](CrustaceanCollector<CrustaceanKey> identifier) {
		crustacean_library_trace_identifier(textOf(release), textOf(base), thread, identifier);
	});
}
