#include "CrustaceanAllowance.h"

static_assert(sizeof(GrvTransactionRateInfo) == 96);

GrvTransactionRateInfo::GrvTransactionRateInfo(double rate) : smoothRate(0), smoothReleased(0) {
	crustacean_rate_allowance_open(this, rate, SERVER_KNOBS->START_TRANSACTION_RATE_WINDOW);
}
void GrvTransactionRateInfo::startReleaseWindow() {
	crustacean_rate_allowance_start_window(this, crustaceanRelease());
}
bool GrvTransactionRateInfo::canStart(int64_t numAlreadyStarted, int64_t count) const {
	return crustacean_rate_allowance_admits(this, numAlreadyStarted, count, crustaceanRelease());
}
void GrvTransactionRateInfo::endReleaseWindow(int64_t numStarted, bool queueEmpty, double elapsed) {
	crustacean_rate_allowance_end_window(this, numStarted, queueEmpty, elapsed, crustaceanRelease());
}
void GrvTransactionRateInfo::disable() {
	crustacean_rate_allowance_disable(this);
}
void GrvTransactionRateInfo::setRate(double rate) {
	crustacean_rate_allowance_set_rate(this, rate);
}
