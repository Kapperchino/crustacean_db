#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/Tuple.h"

struct CrustaceanMappedKey {
	Key key;
};

extern "C" {
void crustacean_mapped_key_receive(CrustaceanMappedKey* mapped, CrustaceanKey key) {
	mapped->key = Key(toRef(key));
}
CrustaceanOutcome crustacean_mapper_shape(CrustaceanKey mapper);
CrustaceanOutcome crustacean_mapper_map(CrustaceanKey mapper,
                                        CrustaceanKey key,
                                        CrustaceanKey value,
                                        CrustaceanMappedKey* mapped);
}

inline uint64_t crustaceanMapperResult(CrustaceanOutcome outcome) {
	if (outcome.state == CrustaceanState::Failed) {
		throw toError(outcome);
	}
	return outcome.value;
}

void preprocessMappedKey(Tuple& mapper, std::vector<Optional<Tuple>>&, bool& isRangeQuery) {
	const Key text = mapper.pack();
	isRangeQuery = crustaceanMapperResult(crustacean_mapper_shape(toCrustacean(text)));
}

Key constructMappedKey(KeyValueRef* row, std::vector<Optional<Tuple>>&, Tuple& mapper) {
	const Key text = mapper.pack();
	CrustaceanMappedKey mapped;
	crustaceanMapperResult(
	    crustacean_mapper_map(toCrustacean(text), toCrustacean(row->key), toCrustacean(row->value), &mapped));
	return mapped.key;
}
