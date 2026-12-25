#pragma once
#include "CrustaceanFlow.h"
#include "flow/Platform.h"
#include <string>

using CrustaceanWorkerNames = void (*)(void* names, CrustaceanKey name);

inline CrustaceanKey crustaceanWorkerKey(const std::string& text) {
	return { reinterpret_cast<const uint8_t*>(text.data()), text.size() };
}

inline std::string crustaceanWorkerText(CrustaceanKey text) {
	return toRef(text).toString();
}

inline void crustaceanWorkerName(void* name, CrustaceanKey text) {
	*static_cast<std::string*>(name) = crustaceanWorkerText(text);
}

inline std::string crustaceanWorkerPath(CrustaceanKey folder, CrustaceanKey name) {
	return joinPath(crustaceanWorkerText(folder), crustaceanWorkerText(name));
}
