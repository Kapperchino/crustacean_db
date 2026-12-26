#pragma once
#include "CrustaceanMetadata.h"
#include "fdbclient/CoordinationInterface.h"

struct CrustaceanRotation {
	size_t current, connected;
};

struct CrustaceanLeaderNominee {
	int32_t present, elsewhere;
	uint64_t first, second;
};

struct CrustaceanNominees {
	const CrustaceanLeaderNominee* first;
	size_t count;
};

struct CrustaceanPoll {
	enum Kind : int32_t { Nobody, Favourite, Elected, Forwarded };
	Kind kind;
	int32_t nominee;
};

extern "C" {
int32_t crustacean_cluster_key_read(CrustaceanKey text, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_connection_read(CrustaceanKey text, CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_rotation_advance(CrustaceanRotation*, size_t coordinators);
CrustaceanPoll crustacean_nominees_poll(CrustaceanNominees);
}

struct CrustaceanConnection {
	Key key, description;
	std::vector<std::string> coordinators;

	static CrustaceanConnection read(const std::string& text);
	static CrustaceanConnection readKey(const std::string& key);
};

Optional<std::pair<LeaderInfo, bool>> crustaceanLeader(const std::vector<Optional<LeaderInfo>>& nominees);
