#pragma once
#include "CrustaceanPrecedence.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanRecord {
	uint64_t id[2];
	int64_t generation;
};
struct CrustaceanApplication {
	CrustaceanRecord record, known;
	int32_t acquainted, directory, initialClass;
};
struct CrustaceanReignArrival {
	uint64_t newcomer[2], recruit[2], incumbent[2];
	int32_t abroad, recruiting, occupied;
};
enum class CrustaceanClassChoice : int32_t { Requested, Initial, Listed };
enum class CrustaceanReception : int32_t { TurnedAway, Expected, AlreadySeated, Seated, Superseding };

extern "C" {
CrustaceanClassChoice crustacean_class_choice(const CrustaceanApplication&);
CrustaceanReception crustacean_reception(const CrustaceanReignArrival&);
int32_t crustacean_proximity(int32_t controller,
                             CrustaceanKey dataCenter,
                             const CrustaceanProposal& proposed,
                             const CrustaceanProposal& adopted);
}

ProcessClass crustaceanClass(const ClusterControllerData&, const RegisterWorkerRequest&);
Optional<uint8_t> crustaceanProximity(const ClusterControllerData&, const RegisterWorkerRequest&);
CrustaceanReception crustaceanReception(const ClusterControllerData&,
                                        const LocalityData& host,
                                        UID newcomer,
                                        const Optional<UID>& recruit,
                                        const Optional<UID>& incumbent);
