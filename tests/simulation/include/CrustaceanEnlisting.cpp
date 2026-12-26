#include "CrustaceanEnlisting.h"

extern "C" {
void crustacean_enlisting_worker(const RecruitStorageReply* candidate,
                                 CrustaceanCollector<CrustaceanEnlistWorker> worker) {
	const auto& found = candidate->worker;
	const std::string id = format("%016llx", found.id().first());
	const std::string address = found.address().toString();
	const std::string locality = found.locality.toString();
	const Optional<Key> datacenter = found.locality.dcId();
	const Optional<Key> hall = found.locality.dataHallId();
	const auto attribute = [](const Optional<Key>& value) -> CrustaceanEnlistAttribute {
		return { value.present() ? crustaceanEnlistText(value.get()) : CrustaceanKey{ nullptr, 0 },
			     crustaceanAnswer(value.present()) };
	};
	worker({ toCrustacean(crustaceanHome(found.stableAddress())),
	         crustaceanEnlistText(id),
	         crustaceanEnlistText(address),
	         crustaceanEnlistText(locality),
	         attribute(datacenter),
	         attribute(hall) });
}
void crustacean_enlisting_forget(const RecruitStorageReply* candidate) {
	delete candidate;
}
CrustaceanEnlistHired crustacean_enlisting_hired(const ErrorOr<InitializeStorageReply>* hired) {
	return hired->isError()
	           ? CrustaceanEnlistHired{ failed(hired->getError()), { 0, 0 }, 0 }
	           : CrustaceanEnlistHired{ { 0, CrustaceanState::Ready, 0, 0 },
		                                crustaceanServer(hired->get().interf.id()),
		                                hired->get().addedVersion };
}
void crustacean_enlisting_dismiss(const ErrorOr<InitializeStorageReply>* hired) {
	delete hired;
}
}
