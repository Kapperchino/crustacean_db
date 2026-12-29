#pragma once

Future<Void> ConfigBroadcaster::lockConfigNodes(ServerCoordinators coordinators) {
	const CoordinatorsHash cluster = std::hash<std::string>()(coordinators.ccr->getConnectionString().toString());
	std::vector<Future<Void>> locks;
	for (const auto& server : coordinators.configServers) {
		const ConfigFollowerLockRequest request{ cluster };
		locks.push_back(server.hostname.present()
		                    ? retryGetReplyFromHostname(request, server.hostname.get(), WLTOKEN_CONFIGFOLLOWER_LOCK)
		                    : retryBrokenPromise(server.lock, request));
	}
	return locks.empty() ? Future<Void>(Void()) : quorum(locks, locks.size() / 2 + 1);
}
