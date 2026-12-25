#include "flow/IRandom.h"

extern "C" uint32_t crustacean_draw() {
	return deterministicRandom()->randomUInt32();
}
