#include "CrustaceanTaskBucket.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/DatabaseContext.h"
#include <cstdlib>
#include <numeric>

enum class CrustaceanTally : int32_t { ChecksStarted, Failures, TasksStarted, Idle, ChecksFinished };

struct CrustaceanTaskParameter {
	CrustaceanKey name, value;
};

#ifdef CRUSTACEAN_SHADOW
enum class CrustaceanTaskPort { Everything, Buckets, Nothing, ByProcess };

static CrustaceanTaskPort chosenTaskPort() {
	const char* chosen = std::getenv("CRUSTACEAN_TASKS");
	const std::string name = chosen ? chosen : "everything";
	return name == "buckets"      ? CrustaceanTaskPort::Buckets
	       : name == "nothing"    ? CrustaceanTaskPort::Nothing
	       : name == "by-process" ? CrustaceanTaskPort::ByProcess
	                              : CrustaceanTaskPort::Everything;
}
static const CrustaceanTaskPort taskPort = chosenTaskPort();

static bool isOnPortedProcess() {
	std::string address = g_network->getLocalAddress().ip.toString();
	return std::accumulate(address.begin(), address.end(), 0) & 1;
}
bool crustaceanPortsTasks() {
	switch (taskPort) {
	case CrustaceanTaskPort::Nothing:
		return false;
	case CrustaceanTaskPort::ByProcess:
		return isOnPortedProcess();
	case CrustaceanTaskPort::Everything:
	case CrustaceanTaskPort::Buckets:
		return true;
	}
	UNREACHABLE();
}
bool crustaceanPortsFileTasks() {
	return taskPort != CrustaceanTaskPort::Buckets;
}
#else
bool crustaceanPortsTasks() {
	return true;
}
bool crustaceanPortsFileTasks() {
	return true;
}
#endif

extern "C" {
Task* crustacean_task_blank() {
	return new Task();
}
void crustacean_task_retain(Task* task) {
	task->addref();
}
void crustacean_task_release(Task* task) {
	task->delref();
}
CrustaceanKey crustacean_task_key(Task* task) {
	return toCrustacean(task->key);
}
int64_t crustacean_task_deadline(Task* task) {
	return task->timeoutVersion;
}
void crustacean_task_postpone(Task* task, int64_t deadline) {
	task->timeoutVersion = deadline;
}
void crustacean_task_claim(Task* task, CrustaceanKey key, int64_t deadline) {
	task->key = toRef(key);
	task->timeoutVersion = deadline;
}
int32_t crustacean_task_find(Task* task, CrustaceanKey name, CrustaceanKey* value) {
	auto found = task->params.find(toRef(name));
	bool exists = found != task->params.end();
	if (exists) {
		*value = toCrustacean(found->value);
	}
	return exists;
}
CrustaceanKey crustacean_task_demand(Task* task, CrustaceanKey name) {
	return toCrustacean(task->params[toRef(name)]);
}
void crustacean_task_set(Task* task, CrustaceanKey name, CrustaceanKey value) {
	task->params[toRef(name)] = toRef(value);
}
void crustacean_task_parameters(Task* task, CrustaceanCollector<CrustaceanTaskParameter> parameters) {
	for (auto& parameter : task->params) {
		parameters({ toCrustacean(parameter.key), toCrustacean(parameter.value) });
	}
}
CrustaceanOperation* crustacean_task_hold(Task* task) {
	return toOperation(task->extendMutex.take());
}
void crustacean_task_let_go(Task* task) {
	task->extendMutex.release();
}

void crustacean_task_workshop_drop(CrustaceanTaskWorkshop* workshop) {
	delete workshop;
}
void crustacean_task_workshop_count(CrustaceanTaskWorkshop* workshop, CrustaceanTally tally) {
	switch (tally) {
	case CrustaceanTally::ChecksStarted:
		++workshop->bucket->dispatchSlotChecksStarted;
		break;
	case CrustaceanTally::Failures:
		++workshop->bucket->dispatchErrors;
		break;
	case CrustaceanTally::TasksStarted:
		++workshop->bucket->dispatchDoTasks;
		break;
	case CrustaceanTally::Idle:
		++workshop->bucket->dispatchEmptyTasks;
		break;
	case CrustaceanTally::ChecksFinished:
		++workshop->bucket->dispatchSlotChecksComplete;
		break;
	}
}

TaskFuncBase* crustacean_task_craft(CrustaceanKey kind) {
	return TaskFuncBase::isValidTaskType(toRef(kind)) ? TaskFuncBase::create(Key(toRef(kind))).extractPtr() : nullptr;
}
void crustacean_task_craft_drop(TaskFuncBase* craft) {
	craft->delref();
}
CrustaceanOperation* crustacean_task_craft_execute(TaskFuncBase* craft,
                                                   CrustaceanTaskWorkshop* workshop,
                                                   DatabaseContext* database,
                                                   Task* task) {
	return toOperation(guarded([&] {
		return craft->execute(Database(Reference<DatabaseContext>::addRef(database)),
		                      workshop->bucket,
		                      workshop->futures,
		                      Reference<Task>::addRef(task));
	}));
}
CrustaceanOperation* crustacean_task_craft_finish(TaskFuncBase* craft,
                                                  CrustaceanTaskWorkshop* workshop,
                                                  CrustaceanBackupTransaction* transaction,
                                                  Task* task) {
	return toOperation(guarded([&] {
		return craft->finish(
		    toReadYourWrites(transaction), workshop->bucket, workshop->futures, Reference<Task>::addRef(task));
	}));
}
CrustaceanOperation* crustacean_task_craft_blame(TaskFuncBase* craft,
                                                 DatabaseContext* database,
                                                 Task* task,
                                                 CrustaceanOutcome outcome) {
	return toOperation(guarded([&] {
		return craft->handleError(
		    Database(Reference<DatabaseContext>::addRef(database)), Reference<Task>::addRef(task), toError(outcome));
	}));
}

double crustacean_task_poll_seconds(const CrustaceanTaskPoll* poll) {
	return **poll;
}
void crustacean_task_poll_drop(CrustaceanTaskPoll* poll) {
	delete poll;
}
}
