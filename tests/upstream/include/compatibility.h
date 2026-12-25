#pragma once

#ifndef __cplusplus
#include <stdlib.h>

static inline void* standin_malloc(size_t size) {
	return malloc(size + 1);
}
#define malloc(size) standin_malloc(size)
#endif

#ifdef __cplusplus
#include <cstdint>
#include <cstring>
#include <ios>
#include <string>

#ifdef _LIBCPP_VERSION
template <>
struct std::char_traits<uint8_t> {
	using char_type = uint8_t;
	using int_type = unsigned int;
	using off_type = std::streamoff;
	using pos_type = std::streampos;
	using state_type = std::mbstate_t;

	static void assign(char_type& target, const char_type& value) noexcept { target = value; }
	static char_type* assign(char_type* target, size_t count, char_type value) {
		return static_cast<char_type*>(std::memset(target, value, count));
	}
	static bool eq(char_type left, char_type right) noexcept { return left == right; }
	static bool lt(char_type left, char_type right) noexcept { return left < right; }
	static int compare(const char_type* left, const char_type* right, size_t count) {
		return count == 0 ? 0 : std::memcmp(left, right, count);
	}
	static size_t length(const char_type* text) { return std::strlen(reinterpret_cast<const char*>(text)); }
	static const char_type* find(const char_type* text, size_t count, const char_type& value) {
		return count == 0 ? nullptr : static_cast<const char_type*>(std::memchr(text, value, count));
	}
	static char_type* move(char_type* target, const char_type* source, size_t count) {
		return count == 0 ? target : static_cast<char_type*>(std::memmove(target, source, count));
	}
	static char_type* copy(char_type* target, const char_type* source, size_t count) {
		return count == 0 ? target : static_cast<char_type*>(std::memcpy(target, source, count));
	}
	static char_type to_char_type(int_type value) noexcept { return static_cast<char_type>(value); }
	static int_type to_int_type(char_type value) noexcept { return value; }
	static bool eq_int_type(int_type left, int_type right) noexcept { return left == right; }
	static int_type eof() noexcept { return static_cast<int_type>(-1); }
	static int_type not_eof(int_type value) noexcept { return value == eof() ? 0 : value; }
};
#endif
#endif
