#pragma once
#include "CrustaceanBytes.h"
#include "flow/DeterministicRandom.h"

struct CrustaceanTreeCursor;

struct CrustaceanTreeRecord {
	CrustaceanKey key, value;
	uint32_t hasValue;
};

struct CrustaceanTreeRecords {
	const CrustaceanTreeRecord* first;
	size_t count;
};

struct CrustaceanTreeRegion {
	uint8_t* first;
	size_t count;
};

enum class CrustaceanTreeSeek : uint32_t { LessThan, AtMost, GreaterThan, AtLeast };

extern "C" {
size_t crustacean_redwood_build(CrustaceanTreeRegion,
                                CrustaceanTreeRecords,
                                const CrustaceanTreeRecord* lower,
                                const CrustaceanTreeRecord* upper);
CrustaceanTreeCursor* crustacean_redwood_cursor_open(const CrustaceanTreeRecord* lower,
                                                 const CrustaceanTreeRecord* upper,
                                                 int64_t* meter);
CrustaceanTreeCursor* crustacean_redwood_cursor_clone(const CrustaceanTreeCursor*);
void crustacean_redwood_cursor_close(CrustaceanTreeCursor*);
int32_t crustacean_redwood_cursor_insert(const CrustaceanTreeCursor*,
                                         CrustaceanTreeRegion,
                                         const CrustaceanTreeRecord*,
                                         size_t skipped,
                                         size_t maxHeight);
void crustacean_redwood_cursor_erase(CrustaceanTreeCursor*, CrustaceanTreeRegion);
void crustacean_redwood_cursor_seek(CrustaceanTreeCursor*,
                                    CrustaceanKey space,
                                    CrustaceanTreeSeek,
                                    const CrustaceanTreeRecord*,
                                    size_t skipped);
int32_t crustacean_redwood_cursor_matches(const CrustaceanTreeCursor*, CrustaceanKey space, const CrustaceanTreeRecord*);
}

inline CrustaceanTreeRecord toCrustacean(const RedwoodRecordRef& record) {
	return { toCrustacean(record.key), toCrustacean(record.value.orDefault(ValueRef())), record.value.present() };
}

inline int crustaceanBuild(uint8_t* target,
                           int space,
                           const RedwoodRecordRef* begin,
                           const RedwoodRecordRef* end,
                           const RedwoodRecordRef& lower,
                           const RedwoodRecordRef& upper) {
	std::vector<CrustaceanTreeRecord> records;
	records.reserve(end - begin);
	std::transform(begin, end, std::back_inserter(records), [](const RedwoodRecordRef& r) { return toCrustacean(r); });
	auto lowerRecord = toCrustacean(lower);
	auto upperRecord = toCrustacean(upper);
	return crustacean_redwood_build(
	    { target, size_t(space) }, { records.data(), records.size() }, &lowerRecord, &upperRecord);
}

class CrustaceanTreeTwin {
	using Tree = DeltaTree2<RedwoodRecordRef>;

public:
	CrustaceanTreeTwin(const std::vector<RedwoodRecordRef>& items,
	                   const RedwoodRecordRef& lower,
	                   const RedwoodRecordRef& upper,
	                   int space)
	  : bytes(space), twin(space), lower(toCrustacean(lower)), upper(toCrustacean(upper)),
	    cursor(makeReference<Tree::DecodeCache>(lower, upper, &meter), tree()),
	    twinCursor(crustacean_redwood_cursor_open(&this->lower, &this->upper, &twinMeter)) {
		tree()->build(space, items.data(), items.data() + items.size(), &lower, &upper);
		crustaceanBuild(twin.data(), space, items.data(), items.data() + items.size(), lower, upper);
	}

	~CrustaceanTreeTwin() { crustacean_redwood_cursor_close(twinCursor); }

	void insert(const RedwoodRecordRef& record, int maxHeight) {
		auto twinRecord = toCrustacean(record);
		bool inserted = cursor.insert(record, 0, maxHeight);
		ASSERT(crustacean_redwood_cursor_insert(twinCursor, region(), &twinRecord, 0, maxHeight) == inserted);
	}

	void erase() {
		if (cursor.valid()) {
			cursor.erase();
			crustacean_redwood_cursor_erase(twinCursor, region());
		}
	}

	void seek(CrustaceanTreeSeek seek, const RedwoodRecordRef& record) {
		auto twinRecord = toCrustacean(record);
		switch (seek) {
		case CrustaceanTreeSeek::LessThan:
			cursor.seekLessThan(record);
			break;
		case CrustaceanTreeSeek::AtMost:
			cursor.seekLessThanOrEqual(record);
			break;
		case CrustaceanTreeSeek::GreaterThan:
			cursor.seekGreaterThan(record);
			break;
		case CrustaceanTreeSeek::AtLeast:
			cursor.seekGreaterThanOrEqual(record);
			break;
		}
		crustacean_redwood_cursor_seek(twinCursor, view(), seek, &twinRecord, 0);
	}

	void check() {
		ASSERT(bytes == twin);
		auto found = cursor.valid() ? toCrustacean(cursor.get()) : CrustaceanTreeRecord();
		ASSERT(crustacean_redwood_cursor_matches(twinCursor, view(), cursor.valid() ? &found : nullptr));
		{ Tree::Cursor copy = cursor; }
		crustacean_redwood_cursor_close(crustacean_redwood_cursor_clone(twinCursor));
		ASSERT_EQ(meter, twinMeter);
	}

	void test(const std::vector<RedwoodRecordRef>& items) {
		DeterministicRandom random(items.size());
		Arena arena;
		for (int i = 0; i < 20000; ++i) {
			auto known = items[random.randomInt(0, items.size())];
			auto longest = random.random01() < 0.01 ? 9000 : 40;
			RedwoodRecordRef fresh(StringRef(arena, known.key.toString().substr(0, random.randomInt(0, 30)) +
			                                            random.randomAlphaNumeric(random.randomInt(0, longest))),
			                       StringRef(arena, random.randomAlphaNumeric(random.randomInt(0, longest))));
			auto record = random.coinflip() ? known : fresh;
			switch (random.randomInt(0, 3)) {
			case 0:
				insert(record, random.randomInt(5, 30));
				break;
			case 1:
				erase();
				break;
			default:
				seek(CrustaceanTreeSeek(random.randomInt(0, 4)), record);
				break;
			}
			check();
		}
	}

private:
	Tree* tree() { return reinterpret_cast<Tree*>(bytes.data()); }
	CrustaceanTreeRegion region() { return { twin.data(), twin.size() }; }
	CrustaceanKey view() { return { twin.data(), twin.size() }; }

	int64_t meter = 0;
	int64_t twinMeter = 0;
	std::vector<uint8_t> bytes, twin;
	CrustaceanTreeRecord lower, upper;
	Tree::Cursor cursor;
	CrustaceanTreeCursor* twinCursor;
};

inline void crustaceanTestTree(const std::vector<RedwoodRecordRef>& items,
                               const RedwoodRecordRef& lower,
                               const RedwoodRecordRef& upper,
                               int space) {
	CrustaceanTreeTwin twin(items, lower, upper, space);
	twin.test(items);
}
