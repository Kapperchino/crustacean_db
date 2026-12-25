#pragma once

#include "flow/flow.h"

using KeyRef = StringRef;
using Key = Standalone<KeyRef>;
using Value = Standalone<StringRef>;

struct KeyRangeRef {
	StringRef begin;
	StringRef end;

	KeyRangeRef() = default;
	KeyRangeRef(StringRef begin, StringRef end) : begin(begin), end(end) {}
	KeyRangeRef(Arena& arena, const KeyRangeRef& other) : begin(arena, other.begin), end(arena, other.end) {}
};

using KeyRange = Standalone<KeyRangeRef>;
