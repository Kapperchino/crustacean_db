#pragma once
#include "fdbserver/GrvTransactionRateInfo.h"
#include "fdbserver/Knobs.h"

struct CrustaceanRateRelease {
	double window, mostStarted, mostIdleBudget;
};
extern "C" {
void crustacean_rate_allowance_open(GrvTransactionRateInfo*, double rate, double window);
void crustacean_rate_allowance_start_window(GrvTransactionRateInfo*, CrustaceanRateRelease);
int32_t crustacean_rate_allowance_admits(const GrvTransactionRateInfo*, int64_t started, int64_t count, CrustaceanRateRelease);
void crustacean_rate_allowance_end_window(GrvTransactionRateInfo*,
                                     int64_t started,
                                     int32_t queueEmpty,
                                     double elapsed,
                                     CrustaceanRateRelease);
void crustacean_rate_allowance_disable(GrvTransactionRateInfo*);
void crustacean_rate_allowance_set_rate(GrvTransactionRateInfo*, double rate);
}

inline CrustaceanRateRelease crustaceanRelease() {
	return { SERVER_KNOBS->START_TRANSACTION_RATE_WINDOW,
		     SERVER_KNOBS->START_TRANSACTION_MAX_TRANSACTIONS_TO_START,
		     SERVER_KNOBS->START_TRANSACTION_MAX_EMPTY_QUEUE_BUDGET };
}
