#pragma once
#include "fdbclient/NativeAPI.actor.h"

inline void crustaceanEndSpan(Transaction& transaction) {
	Span ended;
	ended = std::move(transaction.span);
}
