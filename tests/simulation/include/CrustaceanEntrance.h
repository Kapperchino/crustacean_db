#pragma once
#include "CrustaceanAdmission.h"
#include "CrustaceanReadYourWrites.h"

enum class CrustaceanOwnStage : int32_t { Open, Committing, Reset };

enum class CrustaceanOwnSight : int32_t { Shown, Ignored };

enum class CrustaceanOwnClaim : int32_t { Conflicting, Free };

enum class CrustaceanOwnIsolation : int32_t { Serializable, Snapshot };

struct CrustaceanOwnCaller {
	CrustaceanOwnStage stage;
	CrustaceanOwnSight sight;
	CrustaceanOwnClaim claim;
	CrustaceanWriter writer;
	CrustaceanKey endOfReads;
	size_t mutationSize, rangeSize;
};

enum class CrustaceanKeyErrand : int32_t { Read, Find, Watch, Clear };

enum class CrustaceanRangeErrand : int32_t { Survey, ReadGranules, NoteRead, ClaimWrite, Clear };

enum class CrustaceanLegacyKey : int32_t {
	Status,
	ClusterFile,
	ConnectionString,
	WorkerInterfaces,
	Reboot,
	Suspend,
	RebootAndCheck,
};

enum class CrustaceanOwnAnswer : int32_t {
	Proceed,
	ProceedWithin,
	Nothing,
	Exhausted,
	Inverted,
	SpecialKeys,
	Legacy,
	UsedDuringCommit,
	AlreadyReset,
	Refused,
	Impossible,
};

struct CrustaceanOwnVerdict {
	CrustaceanOwnAnswer answer;
	int32_t detail;
	int64_t weight;
	size_t begin, end;

	CrustaceanLegacyKey legacy() const { return CrustaceanLegacyKey(detail); }
	KeyRangeRef within(const KeyRangeRef& keys) const {
		return KeyRangeRef(keys.begin.substr(0, begin), keys.end.substr(0, end));
	}
};

struct CrustaceanForeseenKey {
	KeyRange possible;
	Key lowest;
};

enum class CrustaceanEnding : int32_t { Committed, Failed, Untried };

class CrustaceanDebriefedDesk {
public:
	virtual ~CrustaceanDebriefedDesk() {}
	virtual Optional<Future<Void>> attempt() = 0;
	virtual void publish(CrustaceanEnding ending, const std::string& label, const Error& error) = 0;
};

struct CrustaceanDebriefStatement {
	std::string label;
	Optional<std::string> error;
	Version readVersion, commitVersion;
	CrustaceanEnding ending;

	std::string line(const std::string& message) const;
};

struct CrustaceanLongRun {
	double silence, elapsed;
	int32_t retries;
	std::string name;
	Optional<std::string> failure;

	Optional<std::string> warning() const;
};

CrustaceanOwnVerdict crustaceanJudgedRead(const CrustaceanOwnCaller&);
CrustaceanOwnVerdict crustaceanJudgedNote(const CrustaceanOwnCaller&);
CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller&, CrustaceanKeyErrand, KeyRef key);
CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller&, CrustaceanRangeErrand, const KeyRangeRef& keys);
CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller&, const CrustaceanReadQuery&);
CrustaceanOwnVerdict crustaceanJudged(const CrustaceanOwnCaller&, const CrustaceanReadQuery&, CrustaceanOwnIsolation);
CrustaceanOwnVerdict crustaceanJudgedSet(const CrustaceanOwnCaller&, KeyRef key, ValueRef value);
CrustaceanOwnVerdict crustaceanJudgedChange(const CrustaceanOwnCaller&,
                                            uint32_t operation,
                                            KeyRef key,
                                            ValueRef operand,
                                            CrustaceanAtomic& atomic);
std::vector<KeyValue> crustaceanListedConflicts(const std::vector<KeyRange>& ranges, KeyRangeRef within);
CrustaceanForeseenKey crustaceanForeseenKey(KeyRef stamped, Version floor, KeyRef end);
Key crustaceanStampedKey(KeyRef stamped, StringRef stamp);
std::vector<size_t> crustaceanReplayedOptions(const std::vector<int32_t>& options);
Future<Void> crustaceanDebrief(CrustaceanDebriefedDesk*);
