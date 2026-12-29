#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanDistributionSwitch {
	uint64_t holder[2];
	int32_t isOn;
};
extern "C" int32_t crustacean_distribution_switch(CrustaceanDistributionSwitch*,
                                                  int32_t wanted,
                                                  const uint64_t snapshot[2]);

bool DDEnabledState::setDDEnabled(bool status, UID snapUID) {
	TraceEvent("SetDDEnabled").detail("Status", status).detail("SnapUID", snapUID);
	ASSERT(snapUID != UID());
	const uint64_t snapshot[2] = { snapUID.first(), snapUID.second() };
	CrustaceanDistributionSwitch state{ { ddEnabledStatusUID.first(), ddEnabledStatusUID.second() }, ddEnabled };
	const bool isSwitched = crustacean_distribution_switch(&state, status, snapshot);
	ddEnabled = state.isOn;
	ddEnabledStatusUID = UID(state.holder[0], state.holder[1]);
	return isSwitched;
}
