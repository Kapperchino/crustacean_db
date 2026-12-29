#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/FDBTypes.h"

enum class CrustaceanTwinVerdict : int32_t { Different, Alike };
enum class CrustaceanTwinSpelling : int32_t { Plain, Escaped };

struct CrustaceanTwinSelector {
	CrustaceanKey key;
	int32_t orEqual, offset;

	explicit CrustaceanTwinSelector(const KeySelectorRef& selector)
	  : key(toCrustacean(selector.getKey())), orEqual(selector.orEqual), offset(selector.offset) {}
};

struct CrustaceanTwinRow {
	CrustaceanKey key, value;
};

struct CrustaceanTwinDetail {
	CrustaceanKey name, text;
	CrustaceanTwinSpelling spelling;
};

extern "C" {
CrustaceanTwinVerdict crustacean_twin_compare_selectors(CrustaceanTwinSelector storage, CrustaceanTwinSelector test);
void crustacean_twin_describe_selector(CrustaceanTwinSelector, CrustaceanCollector<CrustaceanKey> text);
void crustacean_twin_show_value(CrustaceanKey value, CrustaceanCollector<CrustaceanKey> text);
void crustacean_twin_first_difference(CrustaceanItems<CrustaceanTwinRow> storage,
                                      CrustaceanItems<CrustaceanTwinRow> test,
                                      CrustaceanCollector<CrustaceanTwinDetail>);
}
