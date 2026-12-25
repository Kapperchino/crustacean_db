#pragma once

#include "flow/flow.h"

#define STANDIN_JOIN(left, right) left##right
#define STANDIN_NAME(left, right) STANDIN_JOIN(left, right)
#define TEST_CASE(name) [[maybe_unused]] static Void STANDIN_NAME(standinTest, __LINE__)()
