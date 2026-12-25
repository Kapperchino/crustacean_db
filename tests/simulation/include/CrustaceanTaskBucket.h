#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanItems.h"
#include "fdbclient/TaskBucket.h"

struct CrustaceanTaskWorkshop {
	Reference<TaskBucket> bucket;
	Reference<FutureBucket> futures;
};
struct CrustaceanTaskOffice {
	CrustaceanTaskWorkshop* workshop;
	int64_t rowLimit;
};
struct CrustaceanTaskAccess {
	int32_t systemKeys, lockAware;
};
struct CrustaceanTaskLimits {
	double timeoutCheckOdds, timeoutJitterOffset, timeoutJitterRange, activityCheckSeconds;
	int64_t versionsPerSecond;
	uint32_t highestPriority, timeoutVersions;
	int32_t activityChecks, requeuedKeys;
};
struct CrustaceanTaskBucket {
	CrustaceanTaskOffice office;
	CrustaceanKey space;
	CrustaceanTaskAccess access;
	int32_t background;
	CrustaceanTaskLimits limits;
};
struct CrustaceanMilestones {
	CrustaceanTaskOffice office;
	CrustaceanKey space;
	CrustaceanTaskAccess access;
};
using CrustaceanTaskPoll = std::shared_ptr<double const>;

extern "C" {
void crustacean_task_describe(Task*,
                              CrustaceanKey kind,
                              uint32_t version,
                              CrustaceanKey done,
                              uint32_t priority,
                              uint32_t highestPriority);
CrustaceanOutcome crustacean_task_version(Task*);
CrustaceanOutcome crustacean_task_priority(Task*, uint32_t highestPriority);
void crustacean_task_bind(Task*, CrustaceanKey key, CrustaceanKey value);

CrustaceanOutcome crustacean_task_bucket_add(CrustaceanTaskBucket, CrustaceanBackupTransaction*, Task*, uint8_t* key);
CrustaceanOutcome crustacean_task_bucket_finish(CrustaceanTaskBucket, CrustaceanBackupTransaction*, Task*);
CrustaceanOutcome crustacean_task_bucket_clear(CrustaceanTaskBucket, CrustaceanBackupTransaction*);
CrustaceanOutcome crustacean_task_bucket_pause(CrustaceanTaskBucket, CrustaceanBackupTransaction*);
CrustaceanOutcome crustacean_task_bucket_resume(CrustaceanTaskBucket, CrustaceanBackupTransaction*);
uint64_t crustacean_task_bucket_add_validated(CrustaceanTaskBucket,
                                              CrustaceanBackupTransaction*,
                                              Task*,
                                              CrustaceanKey validationKey,
                                              CrustaceanCompletion);
uint64_t crustacean_task_bucket_claim_one(CrustaceanTaskBucket, CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_task_bucket_stock(CrustaceanTaskBucket, CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_task_bucket_count(CrustaceanTaskBucket, CrustaceanBackupTransaction*, CrustaceanCompletion);
uint64_t crustacean_task_bucket_standing(CrustaceanTaskBucket,
                                         CrustaceanBackupTransaction*,
                                         Task*,
                                         CrustaceanCompletion);
uint64_t crustacean_task_bucket_verify(CrustaceanTaskBucket, CrustaceanBackupTransaction*, Task*, CrustaceanCompletion);
uint64_t crustacean_task_bucket_extend(CrustaceanTaskBucket,
                                       CrustaceanBackupTransaction*,
                                       Task*,
                                       int32_t updated,
                                       int64_t requested,
                                       CrustaceanCompletion);
uint64_t crustacean_task_agent_work(CrustaceanTaskBucket,
                                    DatabaseContext*,
                                    CrustaceanTaskPoll*,
                                    int32_t limit,
                                    CrustaceanCompletion);
uint64_t crustacean_task_agent_work_once(CrustaceanTaskBucket, DatabaseContext*, CrustaceanCompletion);
uint64_t crustacean_task_agent_perform(CrustaceanTaskBucket, DatabaseContext*, Task*, CrustaceanCompletion);
uint64_t crustacean_task_agent_check_activity(CrustaceanTaskBucket, DatabaseContext*, CrustaceanCompletion);

CrustaceanOutcome crustacean_milestones_clear(CrustaceanMilestones, CrustaceanBackupTransaction*);
CrustaceanOutcome crustacean_milestones_create(CrustaceanMilestones, CrustaceanBackupTransaction*, uint8_t* key);
uint64_t crustacean_milestones_stock(CrustaceanMilestones, CrustaceanBackupTransaction*, CrustaceanCompletion);
CrustaceanOutcome crustacean_milestone_block(CrustaceanMilestones,
                                             CrustaceanKey,
                                             CrustaceanBackupTransaction*,
                                             CrustaceanKey block);
uint64_t crustacean_milestone_progress(CrustaceanMilestones,
                                       CrustaceanKey,
                                       CrustaceanBackupTransaction*,
                                       CrustaceanCompletion);
uint64_t crustacean_milestone_reach(CrustaceanMilestones,
                                    CrustaceanKey,
                                    CrustaceanBackupTransaction*,
                                    CrustaceanCompletion);
uint64_t crustacean_milestone_perform_all(CrustaceanMilestones,
                                          CrustaceanKey,
                                          CrustaceanBackupTransaction*,
                                          CrustaceanCompletion);
uint64_t crustacean_milestone_react(CrustaceanMilestones,
                                    CrustaceanKey,
                                    CrustaceanBackupTransaction*,
                                    Task*,
                                    CrustaceanCompletion);
uint64_t crustacean_milestone_react_by_adding(CrustaceanMilestones,
                                              CrustaceanKey,
                                              CrustaceanBackupTransaction*,
                                              Task*,
                                              CrustaceanCompletion);
uint64_t crustacean_milestone_react_by_adding_validated(CrustaceanMilestones,
                                                        CrustaceanKey,
                                                        CrustaceanBackupTransaction*,
                                                        Task*,
                                                        CrustaceanKey validationKey,
                                                        CrustaceanCompletion);
uint64_t crustacean_milestone_unblock(CrustaceanMilestones, CrustaceanBackupTransaction*, Task*, CrustaceanCompletion);
uint64_t crustacean_milestone_join(CrustaceanMilestones,
                                   CrustaceanKey,
                                   CrustaceanBackupTransaction*,
                                   CrustaceanReignItems<CrustaceanKey> others,
                                   CrustaceanCompletion);
uint64_t crustacean_milestone_joined(CrustaceanMilestones,
                                     CrustaceanKey,
                                     CrustaceanBackupTransaction*,
                                     CrustaceanCompletion);
}

using CrustaceanTaskTransaction = Reference<ReadYourWritesTransaction>;

constexpr int CRUSTACEAN_TASK_KEY_LENGTH = 32;

bool crustaceanPortsTasks();
bool crustaceanPortsFileTasks();

template <class T, class Start, class... Arguments>
Future<T> crustaceanTaskActor(Start start, Arguments... arguments) {
	return CrustaceanActor<T>::run([&](CrustaceanCompletion completion) { return start(arguments..., completion); });
}

template <class Create>
Key crustaceanTaskKey(Create create) {
	Key key = makeString(CRUSTACEAN_TASK_KEY_LENGTH);
	demand(create(mutateString(key)));
	return key;
}

inline CrustaceanTaskLimits crustaceanTaskLimits(uint32_t timeoutVersions) {
	return { CLIENT_KNOBS->TASKBUCKET_CHECK_TIMEOUT_CHANCE,
		     CLIENT_KNOBS->TASKBUCKET_TIMEOUT_JITTER_OFFSET,
		     CLIENT_KNOBS->TASKBUCKET_TIMEOUT_JITTER_RANGE,
		     CLIENT_KNOBS->TASKBUCKET_CHECK_ACTIVE_DELAY,
		     int64_t(CLIENT_KNOBS->CORE_VERSIONSPERSECOND),
		     uint32_t(CLIENT_KNOBS->TASKBUCKET_MAX_PRIORITY),
		     timeoutVersions,
		     CLIENT_KNOBS->TASKBUCKET_CHECK_ACTIVE_AMOUNT,
		     CLIENT_KNOBS->TASKBUCKET_MAX_TASK_KEYS };
}
