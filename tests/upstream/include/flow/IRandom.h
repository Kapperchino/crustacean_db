#pragma once

#include <memory>
#include <random>

#include "flow/flow.h"

class IRandom {
public:
	uint64_t randomUInt64() { return engine(); }

private:
	std::mt19937_64 engine{ std::random_device{}() };
};

inline std::shared_ptr<IRandom> deterministicRandom() {
	static const auto shared = std::make_shared<IRandom>();
	return shared;
}
