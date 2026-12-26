#include "CrustaceanWishes.h"

extern "C" {
CrustaceanVerdict crustacean_wish_granted(int32_t option,
                                          CrustaceanWishValue,
                                          CrustaceanWishStanding,
                                          int64_t largestSize);
CrustaceanOutcome crustacean_wish_number(CrustaceanWishValue, int64_t least, int64_t most);
}

CrustaceanVerdict crustaceanGranted(int option,
                                    const Optional<StringRef>& value,
                                    CrustaceanWishStanding standing,
                                    int64_t largestSize) {
	return crustacean_wish_granted(option, toWishValue(value), standing, largestSize);
}

int64_t crustaceanOptionNumber(const Optional<StringRef>& value, int64_t least, int64_t most) {
	const CrustaceanOutcome number = crustacean_wish_number(toWishValue(value), least, most);
	if (number.state != CrustaceanState::Ready) {
		throw toError(number);
	}
	return int64_t(number.value);
}
