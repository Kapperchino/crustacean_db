#pragma once
#include "CrustaceanMessages.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/OnDemandStore.h"

Future<Void> crustaceanRegistry(const GenerationRegInterface&, OnDemandStore*);
Future<Void> crustaceanChamber(const LeaderElectionRegInterface&,
                               OnDemandStore*,
                               UID id,
                               Reference<IClusterConnectionRecord>);
