#pragma once
#include "flow/network.h"
#include <cstring>

struct CrustaceanAddress {
	uint16_t flags, port;
	int32_t family;
	uint32_t four;
	uint8_t six[16];
	int32_t fromHostname;
};
struct CrustaceanReignContact {
	CrustaceanAddress primary, secondary;
	int32_t hasSecondary;
};

inline CrustaceanAddress toCrustacean(const NetworkAddress& address) {
	CrustaceanAddress result{ address.flags, address.port, 4, 0, {}, address.fromHostname };
	if (address.isV6()) {
		result.family = 6;
		memcpy(result.six, address.ip.toV6().data(), sizeof(result.six));
	} else {
		result.four = address.ip.toV4();
	}
	return result;
}

inline CrustaceanReignContact toCrustacean(const NetworkAddressList& addresses) {
	const auto secondary = addresses.secondaryAddress;
	return { toCrustacean(addresses.address),
		     toCrustacean(secondary.present() ? secondary.get() : NetworkAddress()),
		     secondary.present() };
}
