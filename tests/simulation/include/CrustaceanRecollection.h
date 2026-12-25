#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterRecovery.actor.h"

class CrustaceanAnnals;

CrustaceanAnnals* crustaceanAnnals(Reference<ClusterRecoveryData>, Reference<ILogSystem> oldLogSystem, Version popped);
