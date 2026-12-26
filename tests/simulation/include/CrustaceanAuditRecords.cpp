#include "CrustaceanMoves.h"
#include "CrustaceanMoveTransaction.h"
#include "fdbclient/AuditUtils.actor.h"
#include "fdbclient/ClientKnobs.h"
#include "fdbclient/SystemData.h"

struct CrustaceanAuditArchive {
	DatabaseContext* database;
	uint64_t release;
	int32_t rows, bytes;
};
struct CrustaceanAuditSubject {
	int32_t kind;
	CrustaceanId id;
};
struct CrustaceanAuditListing {
	int32_t kind;
	int32_t backward;
	int32_t most;
	int32_t phase;
};
struct CrustaceanAuditPortion {
	int32_t rows, bytes;
};

extern "C" {
uint64_t crustacean_audit_record(const CrustaceanAuditArchive*, CrustaceanAuditSubject, CrustaceanCompletion);
uint64_t crustacean_audit_records(const CrustaceanAuditArchive*, CrustaceanAuditListing, CrustaceanCompletion);
uint64_t crustacean_audit_progress(const CrustaceanAuditArchive*, CrustaceanAuditSubject, CrustaceanSpan, CrustaceanCompletion);
uint64_t crustacean_audit_note(const CrustaceanAuditArchive*,
                               CrustaceanKey stored,
                               const CrustaceanId* server,
                               CrustaceanCompletion);
uint64_t crustacean_audit_property(CrustaceanMoveTransaction*,
                                   CrustaceanAuditPortion,
                                   CrustaceanId server,
                                   CrustaceanSpan,
                                   CrustaceanCompletion);
uint64_t crustacean_audit_census(CrustaceanMoveTransaction*,
                                 CrustaceanAuditPortion,
                                 CrustaceanId observer,
                                 CrustaceanSpan,
                                 CrustaceanCompletion);
}

namespace {

constexpr int32_t EVERY = -1;

CrustaceanAuditArchive archiveOf(const Database& cx) {
	return { cx.getPtr(),
		     currentProtocolVersion().version(),
		     CLIENT_KNOBS->KRM_GET_RANGE_LIMIT,
		     CLIENT_KNOBS->KRM_GET_RANGE_LIMIT_BYTES };
}
CrustaceanAuditPortion portion() {
	return { CLIENT_KNOBS->KRM_GET_RANGE_LIMIT, CLIENT_KNOBS->KRM_GET_RANGE_LIMIT_BYTES };
}
CrustaceanAuditSubject subjectOf(AuditType type, const UID& id) {
	return { int32_t(type), toCrustacean(id) };
}

template <class T, class Start, class Read>
Future<T> asked(Start start, Read read) {
	return map(CrustaceanActor<Value>::run(start), [read](const Value& answer) {
		BinaryReader reader(answer, AssumeVersion(currentProtocolVersion()));
		return read(reader);
	});
}

template <class T, class Read>
std::vector<T> listed(BinaryReader& reader, Read read) {
	int32_t count;
	reader >> count;
	std::vector<T> items;
	for (int32_t index = 0; index < count; ++index) {
		items.push_back(read(reader));
	}
	return items;
}

KeyRange readKeys(BinaryReader& reader) {
	Key begin, end;
	reader >> begin >> end;
	return KeyRangeRef(begin, end);
}

struct Estate {
	KeyRange keys;
	Version version;
	int64_t bytes;
	std::unordered_map<UID, std::vector<KeyRange>> owned;

	explicit Estate(BinaryReader& reader) : keys(readKeys(reader)) {
		reader >> version >> bytes;
		int32_t count;
		reader >> count;
		for (int32_t index = 0; index < count; ++index) {
			uint64_t first, second;
			reader >> first >> second;
			owned[UID(first, second)] = listed<KeyRange>(reader, readKeys);
		}
	}
};

Future<Void> note(const Database& cx, const AuditStorageState& state, const CrustaceanId* server) {
	const Value stored = auditStorageStateValue(state);
	const CrustaceanAuditArchive archive = archiveOf(cx);
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_audit_note(&archive, toCrustacean(stored), server, c); });
}

} // namespace

Future<AuditStorageState> getAuditState(Database const& cx, AuditType const& type, UID const& id) {
	const CrustaceanAuditArchive archive = archiveOf(cx);
	return map(CrustaceanActor<Value>::run(
	               [&](CrustaceanCompletion c) { return crustacean_audit_record(&archive, subjectOf(type, id), c); }),
	           [](const Value& stored) { return decodeAuditStorageState(stored); });
}

Future<std::vector<AuditStorageState>> getAuditStates(Database const& cx,
                                                      AuditType const& type,
                                                      bool const& newFirst,
                                                      Optional<int> const& num,
                                                      Optional<AuditPhase> const& phase) {
	const CrustaceanAuditArchive archive = archiveOf(cx);
	const CrustaceanAuditListing listing = {
		int32_t(type), newFirst, num.orDefault(EVERY), phase.present() ? int32_t(phase.get()) : EVERY
	};
	return asked<std::vector<AuditStorageState>>(
	    [&](CrustaceanCompletion c) { return crustacean_audit_records(&archive, listing, c); },
	    [](BinaryReader& reader) {
		    return listed<AuditStorageState>(reader, [](BinaryReader& reader) {
			    Value stored;
			    reader >> stored;
			    return decodeAuditStorageState(stored);
		    });
	    });
}

Future<std::vector<AuditStorageState>> getAuditStateByRange(Database const& cx,
                                                            AuditType const& type,
                                                            UID const& auditId,
                                                            KeyRange const& range) {
	const CrustaceanAuditArchive archive = archiveOf(cx);
	return asked<std::vector<AuditStorageState>>(
	    [&](CrustaceanCompletion c) {
		    return crustacean_audit_progress(&archive, subjectOf(type, auditId), toCrustacean(range), c);
	    },
	    [type, auditId](BinaryReader& reader) {
		    return listed<AuditStorageState>(reader, [type, auditId](BinaryReader& reader) {
			    AuditStorageState state(auditId, readKeys(reader), type);
			    int32_t phase;
			    reader >> phase >> state.error;
			    state.setPhase(AuditPhase(phase));
			    return state;
		    });
	    });
}

Future<Void> persistAuditStateByRange(Database const& cx, AuditStorageState const& auditState) {
	return note(cx, auditState, nullptr);
}

Future<Void> persistAuditStateByServer(Database const& cx, AuditStorageState const& auditState) {
	const CrustaceanId server = toCrustacean(auditState.auditServerId);
	return note(cx, auditState, &server);
}

Future<AuditGetServerKeysRes> getThisServerKeysFromServerKeys(UID const& serverID,
                                                              Transaction* const& tr,
                                                              KeyRange const& range) {
	return asked<AuditGetServerKeysRes>(
	    [&](CrustaceanCompletion c) {
		    return crustacean_audit_property(
		        toCrustacean(tr), portion(), toCrustacean(serverID), toCrustacean(range), c);
	    },
	    [serverID](BinaryReader& reader) {
		    Estate estate(reader);
		    return AuditGetServerKeysRes(estate.keys, estate.version, serverID, estate.owned[serverID], estate.bytes);
	    });
}

Future<AuditGetKeyServersRes> getShardMapFromKeyServers(UID const& auditServerId,
                                                        Transaction* const& tr,
                                                        KeyRange const& range) {
	return asked<AuditGetKeyServersRes>(
	    [&](CrustaceanCompletion c) {
		    return crustacean_audit_census(
		        toCrustacean(tr), portion(), toCrustacean(auditServerId), toCrustacean(range), c);
	    },
	    [](BinaryReader& reader) {
		    const Estate estate(reader);
		    return AuditGetKeyServersRes(estate.keys, estate.version, estate.owned, estate.bytes);
	    });
}
