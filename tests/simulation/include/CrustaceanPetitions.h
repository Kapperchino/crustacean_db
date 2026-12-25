#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

Future<Void> crustaceanOpenDatabase(ClusterControllerData::DBInfo*, OpenDatabaseRequest);
Future<Void> crustaceanGetServerInfo(ClusterControllerData::DBInfo*,
                                     UID knownServerInfoID,
                                     ReplyPromise<ServerDBInfo>);
Future<Void> crustaceanReceiveAudits(ClusterControllerData*, const ClusterControllerFullInterface&);
