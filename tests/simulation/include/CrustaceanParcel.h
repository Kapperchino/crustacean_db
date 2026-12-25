#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanKeys.h"
#include <memory>

struct CrustaceanScanParcel {
	std::shared_ptr<const void> contents;
};

uint64_t encode(const CrustaceanScanParcel&);

template <class Contents, class T>
CrustaceanOperation* packed(Future<T> future) {
	return awaited(map(future, [](const T& value) { return CrustaceanScanParcel{ std::make_shared<Contents>(value) }; }));
}
