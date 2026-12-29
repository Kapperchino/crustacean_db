#pragma once
#include "CrustaceanBytes.h"

extern "C" {
int32_t crustacean_tuple_offsets(CrustaceanKey packed,
                                 int32_t excludesIncomplete,
                                 int32_t includesOwnKinds,
                                 CrustaceanCollector<size_t>);
int32_t crustacean_tuple_kind(uint8_t code, int32_t* kind);
void crustacean_tuple_write_string(CrustaceanKey content, int32_t isText, CrustaceanCollector<CrustaceanKey>);
void crustacean_tuple_write_integer(int64_t, CrustaceanCollector<CrustaceanKey>);
void crustacean_tuple_write_float(float, CrustaceanCollector<CrustaceanKey>);
void crustacean_tuple_write_double(double, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_tuple_read_string(CrustaceanKey element, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_tuple_read_integer(CrustaceanKey element, int32_t allowsIncomplete, int64_t*);
int32_t crustacean_tuple_read_float(CrustaceanKey element, float*);
int32_t crustacean_tuple_read_double(CrustaceanKey element, double*);
int32_t crustacean_tuple_describe(CrustaceanKey packed, CrustaceanCollector<CrustaceanKey> text);
}
