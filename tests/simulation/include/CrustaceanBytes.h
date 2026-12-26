#pragma once
#include "flow/Arena.h"
#include "flow/Error.h"

struct CrustaceanKey {
	const uint8_t* first;
	size_t count;
};

struct CrustaceanSpan {
	CrustaceanKey begin, end;
};

inline void crustaceanThrow(int32_t code) {
	if (code != error_code_success) {
		throw Error::fromCode(code);
	}
}

inline StringRef toRef(const CrustaceanKey& bytes) {
	return StringRef(bytes.first, bytes.count);
}
inline CrustaceanKey toCrustacean(const StringRef& bytes) {
	return { bytes.begin(), size_t(bytes.size()) };
}

template <class T>
struct CrustaceanCollector {
	void* collected;
	void (*collect)(void* collected, T item);
	void operator()(T item) const { collect(collected, item); }
};

template <class T>
struct CrustaceanItems {
	const T* first;
	size_t count;
};
