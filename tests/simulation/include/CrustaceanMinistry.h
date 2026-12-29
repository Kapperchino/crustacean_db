#pragma once
#include "fdbserver/ClusterRecovery.actor.h"

Future<Void> crustaceanRelayDisturbances(Reference<ClusterRecoveryData>, Reference<ILogSystem>);
Future<Void> crustaceanRelocateCoordinators(Reference<ClusterRecoveryData>);
Future<Void> crustaceanWatchConfiguration(Reference<ClusterRecoveryData>, Database);
Future<Void> crustaceanRecruitBackupWorkers(Reference<ClusterRecoveryData>, Database);
Future<Void> crustaceanPublishLogs(Reference<ClusterRecoveryData>, Database);
