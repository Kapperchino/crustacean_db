#include "CrustaceanAdmission.h"
#include "CrustaceanWishes.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/Tenant.h"

struct CrustaceanKeyExtent {
	int32_t isPresent;
	size_t begin, end;
};

extern "C" {
CrustaceanOutcome crustacean_admission_atomic(const CrustaceanWriter*,
                                              uint32_t operation,
                                              CrustaceanKey key,
                                              CrustaceanKey operand,
                                              CrustaceanAtomic*);
CrustaceanOutcome crustacean_admission_set(CrustaceanKeyLimits,
                                           CrustaceanAddressing,
                                           CrustaceanKey key,
                                           CrustaceanKey value);
size_t crustacean_admission_longest(CrustaceanKeyLimits, CrustaceanAddressing, CrustaceanKey key);
CrustaceanKeyExtent crustacean_admission_shortened(CrustaceanKeyLimits, CrustaceanKey begin, CrustaceanKey end);
CrustaceanOutcome crustacean_own_wish_granted(int32_t option, CrustaceanWishValue, int32_t isUsed, CrustaceanOwnGrant*);
CrustaceanOutcome crustacean_environment_number(CrustaceanKey text, int64_t* number, bool* isReadable);
CrustaceanOutcome crustacean_network_wish_granted(int32_t option,
                                                  CrustaceanWishValue,
                                                  int32_t servesOneVersion,
                                                  int32_t isSetupBegun,
                                                  CrustaceanNetworkGrant*);
}

static void throwUnlessReady(const CrustaceanOutcome& outcome) {
	if (outcome.state != CrustaceanState::Ready) {
		throw toError(outcome);
	}
}

static StringRef paddedWithZeros(StringRef text, size_t padding, Arena& arena) {
	return padding ? text.withSuffix("\x00\x00\x00\x00"_sr.substr(0, padding), arena) : StringRef(arena, text);
}

KeyRef CrustaceanAtomic::key(KeyRef key, Arena& arena) const {
	return paddedWithZeros(key, keyPadding, arena);
}

ValueRef CrustaceanAtomic::operand(ValueRef operand, Arena& arena) const {
	return paddedWithZeros(operand, operandPadding, arena);
}

CrustaceanKeyLimits crustaceanKeyLimits() {
	return { size_t(CLIENT_KNOBS->KEY_SIZE_LIMIT),
		     size_t(CLIENT_KNOBS->SYSTEM_KEY_SIZE_LIMIT),
		     size_t(TenantAPI::PREFIX_SIZE),
		     size_t(CLIENT_KNOBS->VALUE_SIZE_LIMIT) };
}

CrustaceanAtomic crustaceanAdmittedAtomic(const CrustaceanWriter& writer,
                                          uint32_t operation,
                                          KeyRef key,
                                          ValueRef operand) {
	CrustaceanAtomic atomic;
	throwUnlessReady(
	    crustacean_admission_atomic(&writer, operation, toCrustacean(key), toCrustacean(operand), &atomic));
	return atomic;
}

void crustaceanAdmitSet(KeyRef key, ValueRef value, CrustaceanAddressing addressing) {
	throwUnlessReady(
	    crustacean_admission_set(crustaceanKeyLimits(), addressing, toCrustacean(key), toCrustacean(value)));
}

KeyRangeRef crustaceanShortened(KeyRangeRef keys) {
	const CrustaceanKeyExtent extent =
	    crustacean_admission_shortened(crustaceanKeyLimits(), toCrustacean(keys.begin), toCrustacean(keys.end));
	return extent.isPresent ? KeyRangeRef(keys.begin.substr(0, extent.begin), keys.end.substr(0, extent.end))
	                        : KeyRangeRef();
}

size_t crustaceanLongestKey(KeyRef key, CrustaceanAddressing addressing) {
	return crustacean_admission_longest(crustaceanKeyLimits(), addressing, toCrustacean(key));
}

CrustaceanOwnGrant crustaceanOwnGranted(int option, const Optional<StringRef>& value, bool isUsed) {
	CrustaceanOwnGrant grant;
	throwUnlessReady(crustacean_own_wish_granted(option, toWishValue(value), isUsed, &grant));
	return grant;
}

CrustaceanNetworkGrant crustaceanNetworkGranted(int option,
                                                const Optional<StringRef>& value,
                                                bool servesOneVersion,
                                                bool isSetupBegun) {
	CrustaceanNetworkGrant grant;
	throwUnlessReady(
	    crustacean_network_wish_granted(option, toWishValue(value), servesOneVersion, isSetupBegun, &grant));
	return grant;
}

Optional<int64_t> crustaceanEnvironmentNumber(StringRef text) {
	int64_t number;
	bool isReadable;
	throwUnlessReady(crustacean_environment_number(toCrustacean(text), &number, &isReadable));
	return isReadable ? Optional<int64_t>(number) : Optional<int64_t>();
}
