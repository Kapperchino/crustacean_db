#include "CrustaceanChore.h"

extern "C" {
void crustacean_chore_drop(CrustaceanChore* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_chore_listen(CrustaceanChore* desk, size_t call) {
	return desk->listen(call);
}
CrustaceanOutcome crustacean_chore_answer(CrustaceanChore* desk, size_t call) {
	return attempted([&] { return desk->answer(call); });
}
}
