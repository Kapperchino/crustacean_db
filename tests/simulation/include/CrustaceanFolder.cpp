#include "CrustaceanFolder.h"
#include "flow/FaultInjection.h"
#include "flow/IAsyncFile.h"

extern "C" {
CrustaceanOutcome crustacean_folder_sabotage(CrustaceanKey context) {
	return attempted([&] { INJECT_BLOB_FAULT(http_request_failed, toRef(context).toString().c_str()); });
}
CrustaceanOperation* crustacean_folder_publish(IAsyncFile* raw, CrustaceanKey path) {
	return toOperation(guarded([&] {
		Reference<IAsyncFile> file(raw);
		std::string name = file->getFilename();
		file.clear();
		return IAsyncFileSystem::filesystem()->renameFile(name, toRef(path).toString());
	}));
}
}
