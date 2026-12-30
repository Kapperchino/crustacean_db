#pragma once
#include "foundationdb/FDBOptions.g.h"
#define ERROR(name, number, description) constexpr int error_code_##name = number;
#include "flow/error_definitions.h"
#undef ERROR
