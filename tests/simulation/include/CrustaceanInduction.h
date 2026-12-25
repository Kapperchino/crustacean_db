#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterRecovery.actor.h"

Future<Void> crustaceanInduct(Reference<ClusterRecoveryData>);
