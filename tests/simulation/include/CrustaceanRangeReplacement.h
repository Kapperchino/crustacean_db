#pragma once
#include "CrustaceanChore.h"

Future<Void> IKeyValueStore::replaceRange(KeyRange range, Standalone<VectorRef<KeyValueRef>> data) {
	constexpr int batch = 1001;
	const auto next = std::make_shared<int>(0);
	const auto setSome = [this, data, next]() {
		const int end = std::min(data.size(), *next + batch);
		const bool isFull = end - *next == batch;
		for (; *next < end; ++*next) {
			set(data[*next]);
		}
		return isFull;
	};
	Future<Void> replaced = Void();
	if (!range.empty()) {
		clear(range);
		replaced = setSome() ? crustaceanRounds([]() { return yield(); }, setSome) : Future<Void>(Void());
	}
	return replaced;
}
