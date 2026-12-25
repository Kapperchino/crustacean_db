#pragma once
#include "CrustaceanFlow.h"
#include <vector>

template <class T>
struct CrustaceanReignItems {
	const T* first;
	size_t count;

	CrustaceanReignItems(const std::vector<T>& items) : first(items.data()), count(items.size()) {}
	CrustaceanReignItems() : first(nullptr), count(0) {}
};
