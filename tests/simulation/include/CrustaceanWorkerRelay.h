#pragma once
#include "fdbserver/WorkerInterface.actor.h"

enum class CrustaceanWorkerReceipt : int32_t { Outdated, FromAnotherController, New, Known };

Future<std::vector<Endpoint>> crustaceanWorkerRelay(UpdateServerDBInfoRequest,
                                                    int amount,
                                                    const Optional<Endpoint>& behind);
CrustaceanWorkerReceipt crustaceanWorkerReceive(const ServerDBInfo& received,
                                                const ServerDBInfo& held,
                                                const Optional<ClusterControllerFullInterface>& controller);
void crustaceanWorkerAnnounce(const ServerDBInfo&);
