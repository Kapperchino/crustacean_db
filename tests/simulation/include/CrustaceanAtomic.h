#pragma once
#include "CrustaceanBytes.h"

extern "C" void crustacean_atomic_apply(uint8_t type,
                                        const CrustaceanKey* existing,
                                        CrustaceanKey operand,
                                        void* context,
                                        void (*emit)(void*, CrustaceanKey));

inline ValueRef crustaceanAtomic(MutationRef::Type type,
                                 const Optional<ValueRef>& existing,
                                 const ValueRef& operand,
                                 Arena& arena) {
	struct Result {
		Arena& arena;
		ValueRef value;
	} result{ arena, ValueRef() };
	CrustaceanKey current = existing.present() ? toCrustacean(existing.get()) : CrustaceanKey{ nullptr, 0 };
	crustacean_atomic_apply(type,
	                        existing.present() ? &current : nullptr,
	                        toCrustacean(operand),
	                        &result,
	                        [](void* context, CrustaceanKey value) {
		                        Result* result = static_cast<Result*>(context);
		                        result->value = ValueRef(result->arena, StringRef(value.first, value.count));
	                        });
	return result.value;
}

#define doLittleEndianAdd(existing, operand, arena) crustaceanAtomic(MutationRef::AddValue, existing, operand, arena)
#define doAnd(existing, operand, arena) crustaceanAtomic(MutationRef::And, existing, operand, arena)
#define doOr(existing, operand, arena) crustaceanAtomic(MutationRef::Or, existing, operand, arena)
#define doXor(existing, operand, arena) crustaceanAtomic(MutationRef::Xor, existing, operand, arena)
#define doAppendIfFits(existing, operand, arena) crustaceanAtomic(MutationRef::AppendIfFits, existing, operand, arena)
#define doMax(existing, operand, arena) crustaceanAtomic(MutationRef::Max, existing, operand, arena)
#define doMin(existing, operand, arena) crustaceanAtomic(MutationRef::Min, existing, operand, arena)
#define doByteMin(existing, operand, arena) crustaceanAtomic(MutationRef::ByteMin, existing, operand, arena)
#define doByteMax(existing, operand, arena) crustaceanAtomic(MutationRef::ByteMax, existing, operand, arena)
#define doMinV2(existing, operand, arena) crustaceanAtomic(MutationRef::MinV2, existing, operand, arena)
#define doAndV2(existing, operand, arena) crustaceanAtomic(MutationRef::AndV2, existing, operand, arena)
