#include "CrustaceanSpecialRegistry.h"

struct CrustaceanSpecialRegistration {
	CrustaceanSpecialBook book;
	int32_t module, type;
	CrustaceanKey begin, end;
};

extern "C" void crustacean_special_registry(int32_t apiVersion, CrustaceanCollector<CrustaceanSpecialRegistration>);

std::vector<CrustaceanSpecialEntry> crustaceanSpecialRegistry(int apiVersion) {
	std::vector<CrustaceanSpecialEntry> entries;
	crustacean_special_registry(
	    apiVersion, { &entries, [](void* entries, CrustaceanSpecialRegistration entry) {
		                 static_cast<std::vector<CrustaceanSpecialEntry>*>(entries)->push_back(
		                     { entry.book,
		                       SpecialKeySpace::MODULE(entry.module),
		                       SpecialKeySpace::IMPLTYPE(entry.type),
		                       KeyRange(KeyRangeRef(toRef(entry.begin), toRef(entry.end))) });
	                 } });
	return entries;
}
