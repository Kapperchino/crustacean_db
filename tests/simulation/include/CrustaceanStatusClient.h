#pragma once
#include "fdbclient/ClusterInterface.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/Status.h"

Future<StatusObject> crustaceanFetchStatus(Reference<IClusterConnectionRecord> cluster,
                                           Reference<AsyncVar<Optional<ClusterInterface>>> leader);
Future<Void> crustaceanExpireStatus(Database db);
