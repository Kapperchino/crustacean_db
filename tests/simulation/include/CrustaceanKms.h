#pragma once
#include "fdbserver/KmsConnectorInterface.h"
#include "flow/flow.h"

Future<Void> crustaceanSimulatedKms(const KmsConnectorInterface&);
