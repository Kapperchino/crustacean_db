#include "CrustaceanConnection.h"
#include "CrustaceanMultiVersion.h"

template <class Read>
static std::vector<std::string> collect(const std::string& text, Read read) {
	std::vector<std::string> parts;
	crustaceanThrow(
	    read(toCrustacean(StringRef(text)), CrustaceanCollector<CrustaceanKey>{ &parts, [](void* parts, CrustaceanKey part) {
		                                   static_cast<std::vector<std::string>*>(parts)->push_back(toRef(part).toString());
	                                   } }));
	return parts;
}

static CrustaceanConnection toConnection(const std::vector<std::string>& parts) {
	return { Key(parts[0]), Key(parts[1]), std::vector<std::string>(parts.begin() + 2, parts.end()) };
}

CrustaceanConnection CrustaceanConnection::read(const std::string& text) {
	return toConnection(collect(text, crustacean_connection_read));
}

CrustaceanConnection CrustaceanConnection::readKey(const std::string& key) {
	return toConnection(collect(key, crustacean_cluster_key_read));
}

Optional<std::pair<LeaderInfo, bool>> crustaceanLeader(const std::vector<Optional<LeaderInfo>>& nominees) {
	std::vector<CrustaceanLeaderNominee> votes;
	votes.reserve(nominees.size());
	for (const auto& nominee : nominees) {
		const LeaderInfo leader = nominee.orDefault(LeaderInfo());
		votes.push_back({ nominee.present(), leader.forward, leader.changeID.first(), leader.changeID.second() });
	}
	const CrustaceanPoll poll = crustacean_nominees_poll({ votes.data(), votes.size() });
	if (poll.kind == CrustaceanPoll::Nobody) {
		return Optional<std::pair<LeaderInfo, bool>>();
	}
	return std::pair<LeaderInfo, bool>(nominees[poll.nominee].get(), poll.kind != CrustaceanPoll::Favourite);
}

std::vector<std::string> crustaceanOptionValues(const std::string& text, char separator) {
	return collect(text, [&](CrustaceanKey value, CrustaceanCollector<CrustaceanKey> receiver) {
		return crustacean_option_values(value, separator, receiver);
	});
}
