#pragma once
#include "fdbserver/WorkerInterface.actor.h"
#include <string>

struct CrustaceanWorkerAlbum;

class CrustaceanWorkerSnapshots : NonCopyable {
public:
	CrustaceanWorkerSnapshots(const std::string& folder, const std::string& coordFolder);
	~CrustaceanWorkerSnapshots();
	Future<Void> receive(const WorkerSnapRequest& request);

private:
	CrustaceanWorkerAlbum* album;
};
