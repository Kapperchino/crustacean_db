#pragma once
#include "CrustaceanAddress.h"

inline NetworkAddress crustaceanWorkerAddress(const CrustaceanAddress& address) {
	IPAddress::IPAddressStore six;
	memcpy(six.data(), address.six, sizeof(address.six));
	NetworkAddress result(address.family == 4 ? IPAddress(address.four) : IPAddress(six), address.port);
	result.flags = address.flags;
	result.fromHostname = NetworkAddressFromHostname(address.fromHostname != 0);
	return result;
}

inline NetworkAddressList crustaceanWorkerAddresses(const CrustaceanReignContact& contact) {
	NetworkAddressList result;
	result.address = crustaceanWorkerAddress(contact.primary);
	if (contact.hasSecondary) {
		result.secondaryAddress = crustaceanWorkerAddress(contact.secondary);
	}
	return result;
}
