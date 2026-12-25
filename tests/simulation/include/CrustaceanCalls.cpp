#include "CrustaceanCalls.h"

extern "C" {

void crustacean_call_withhold(CrustaceanCall* call) {
	call->withhold();
}
void crustacean_call_drop(CrustaceanCall* call) {
	delete call;
}
}
