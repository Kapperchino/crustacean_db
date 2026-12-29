#pragma once
#include "fdbclient/FDBTypes.h"
#include "fdbclient/NativeAPI.actor.h"

Future<Void> crustaceanFetchGranules(const PromiseStream<RangeResult>& results,
                                     Transaction* transaction,
                                     const KeyRange& range,
                                     Version version);
