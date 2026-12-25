#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/FDBTypes.h"
#include <vector>

inline CrustaceanKey toLabel(const Optional<Standalone<StringRef>>& label) {
	static const uint8_t empty = 0;
	return !label.present()      ? CrustaceanKey{ nullptr, 0 }
	       : label.get().empty() ? CrustaceanKey{ &empty, 0 }
	                             : CrustaceanKey{ label.get().begin(), size_t(label.get().size()) };
}

inline std::vector<CrustaceanKey> toLabels(const std::vector<Optional<Standalone<StringRef>>>& labels) {
	std::vector<CrustaceanKey> result;
	for (const auto& label : labels) {
		result.push_back(toLabel(label));
	}
	return result;
}

inline std::vector<CrustaceanKey> toLabels(const Optional<std::vector<Optional<Standalone<StringRef>>>>& labels) {
	return labels.present() ? toLabels(labels.get()) : std::vector<CrustaceanKey>();
}

inline Optional<Standalone<StringRef>> toOptional(const CrustaceanKey& label) {
	return label.first ? Optional<Standalone<StringRef>>(Standalone<StringRef>(toRef(label)))
	                   : Optional<Standalone<StringRef>>();
}
