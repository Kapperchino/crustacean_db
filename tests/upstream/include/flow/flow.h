#pragma once

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#define ASSERT(condition) ((condition) ? void() : ::standin::fail(#condition, __FILE__, __LINE__))
#define ASSERT_LT(left, right) ASSERT((left) < (right))
#define ASSERT_LE(left, right) ASSERT((left) <= (right))
#define UNREACHABLE() ::standin::fail("unreachable", __FILE__, __LINE__)

namespace standin {
[[noreturn]] inline void fail(const char* condition, const char* file, int line) {
	std::fprintf(stderr, "Assertion %s failed @ %s %d\n", condition, file, line);
	std::abort();
}
}

struct Void {};

struct Error {
	int number;
	int code() const { return number; }
};

#define ERROR(name, number, description) \
	enum { error_code_##name = number }; \
	inline Error name() { return Error{ number }; }
#include "flow/error_definitions.h"
#undef ERROR

inline uint16_t bigEndian16(uint16_t value) {
	return __builtin_bswap16(value);
}
inline uint32_t bigEndian32(uint32_t value) {
	return __builtin_bswap32(value);
}
inline uint64_t bigEndian64(uint64_t value) {
	return __builtin_bswap64(value);
}

template <class... Arguments>
std::string format(const char* pattern, Arguments... arguments) {
	std::string text(std::snprintf(nullptr, 0, pattern, arguments...), '\0');
	std::snprintf(text.data(), text.size() + 1, pattern, arguments...);
	return text;
}

class Arena {
public:
	uint8_t* allocate(size_t size) {
		blocks->push_back(std::make_unique<uint8_t[]>(size));
		return blocks->back().get();
	}

private:
	std::shared_ptr<std::deque<std::unique_ptr<uint8_t[]>>> blocks =
	    std::make_shared<std::deque<std::unique_ptr<uint8_t[]>>>();
};

template <class T>
class Standalone : private Arena, public T {
public:
	Standalone() = default;
	Standalone(const T& value) { static_cast<T&>(*this) = T(arena(), value); }
	Standalone(const T& value, const Arena& owner) : Arena(owner), T(value) {}
	Standalone& operator=(const T& value) { return *this = Standalone(value); }
	Arena& arena() { return *this; }
	const Arena& arena() const { return *this; }
};

class StringRef {
public:
	StringRef() = default;
	StringRef(const uint8_t* data, int length) : data(data), length(length) {}
	StringRef(const std::string& text) : StringRef(reinterpret_cast<const uint8_t*>(text.data()), int(text.size())) {}
	StringRef(Arena& arena, const StringRef& other) : length(other.length) {
		uint8_t* copy = arena.allocate(other.length);
		std::copy(other.begin(), other.end(), copy);
		data = copy;
	}

	const uint8_t* begin() const { return data; }
	const uint8_t* end() const { return data + length; }
	int size() const { return length; }
	uint8_t operator[](int index) const { return data[index]; }
	std::string toString() const { return std::string(begin(), end()); }
	std::string printable() const { return toString(); }
	bool operator==(const StringRef& other) const { return std::equal(begin(), end(), other.begin(), other.end()); }
	Standalone<StringRef> withPrefix(const StringRef& prefix) const;

private:
	const uint8_t* data = nullptr;
	int length = 0;
};

inline Standalone<StringRef> StringRef::withPrefix(const StringRef& prefix) const {
	return Standalone<StringRef>(StringRef(prefix.toString() + toString()));
}

inline StringRef operator""_sr(const char* text, size_t length) {
	return StringRef(reinterpret_cast<const uint8_t*>(text), int(length));
}

template <class T>
class VectorRef {
public:
	VectorRef() = default;
	VectorRef(Arena& arena, const VectorRef& other) { append(arena, other.begin(), other.size()); }

	const T* begin() const { return data; }
	int size() const { return length; }
	const T& operator[](int index) const { return data[index]; }

	void reserve(Arena& arena, int wanted) {
		if (wanted > capacity) {
			T* grown = reinterpret_cast<T*>(arena.allocate(wanted * sizeof(T)));
			std::copy(data, data + length, grown);
			data = grown;
			capacity = wanted;
		}
	}
	void append(Arena& arena, const T* values, int count) {
		if (length + count > capacity) {
			reserve(arena, std::max(length + count, 2 * capacity));
		}
		std::copy(values, values + count, data + length);
		length += count;
	}
	void push_back(Arena& arena, T value) { append(arena, &value, 1); }

private:
	T* data = nullptr;
	int length = 0;
	int capacity = 0;
};

class UID {
public:
	UID() = default;
	UID(uint64_t high, uint64_t low) : high(high), low(low) {}
	static UID fromString(const std::string& text) {
		unsigned long long high = 0, low = 0;
		std::sscanf(text.c_str(), "%16llx%16llx", &high, &low);
		return UID(high, low);
	}
	uint64_t first() const { return high; }
	uint64_t second() const { return low; }
	std::string toString() const {
		return format("%016llx%016llx", static_cast<unsigned long long>(high), static_cast<unsigned long long>(low));
	}
	bool operator==(const UID& other) const { return high == other.high && low == other.low; }

private:
	uint64_t high = 0;
	uint64_t low = 0;
};
