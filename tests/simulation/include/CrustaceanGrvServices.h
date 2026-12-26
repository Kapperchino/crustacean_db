#pragma once
#include "CrustaceanBytes.h"

enum class CrustaceanDistributorMove : int32_t { Idle, AskAtOnce, Ask, AskLater, Fail };

extern "C" {
CrustaceanDistributorMove crustacean_grv_distributor_changed(int32_t present);
CrustaceanDistributorMove crustacean_grv_distributor_due(int32_t present);
CrustaceanDistributorMove crustacean_grv_distributor_measured();
CrustaceanDistributorMove crustacean_grv_distributor_failed(int32_t code);
int32_t crustacean_grv_is_removed(uint64_t recruited, uint64_t published, int32_t listed);
int32_t crustacean_grv_ends_quietly(int32_t code);
int64_t crustacean_grv_settings_refreshed(int64_t held, const uint8_t* stored);
int32_t crustacean_grv_settings_serve(int64_t held, int64_t known);
void crustacean_grv_settings_migrate(const double* sampleRate,
                                     const int64_t* sizeLimit,
                                     CrustaceanCollector<CrustaceanKey> rate,
                                     CrustaceanCollector<CrustaceanKey> size);
}
