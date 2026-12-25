#pragma once
#include "CrustaceanBytes.h"

template <class T>
struct CrustaceanBlobItems {
	const T* first;
	size_t count;

	const T* begin() const { return first; }
	const T* end() const { return first + count; }
};
template <class T>
struct CrustaceanBlobSink {
	void* context;
	void (*accept)(void* context, CrustaceanBlobItems<T>);
};

template <class T>
CrustaceanBlobItems<T> toItems(const VectorRef<T>& items) {
	return { items.begin(), size_t(items.size()) };
}
template <class T>
CrustaceanBlobItems<T> toItems(const std::vector<T>& items) {
	return { items.data(), items.size() };
}
template <class T, class Accept>
CrustaceanBlobSink<T> toSink(Accept& accept) {
	return { &accept, [](void* accept, CrustaceanBlobItems<T> items) { (*static_cast<Accept*>(accept))(items); } };
}
