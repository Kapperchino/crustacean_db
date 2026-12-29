#include "CrustaceanRestoreApplier.h"
#include "CrustaceanMailroom.h"

CrustaceanApplierPage CrustaceanApplierLetter::open(UID applier) {
	CrustaceanApplierPage page{};
	page.topic = topic;
	std::visit(CrustaceanOverloads{
	               [&](const RestoreSimpleRequest& req) { page.reply = toCommonReply(req.reply, applier); },
	               [&](const RestoreSendVersionedMutationsRequest& req) {
		               page.reply = toCommonReply(req.reply, applier);
		               changes.reserve(req.versionedMutations.size());
		               for (const VersionedMutation& versioned : req.versionedMutations) {
			               changes.push_back({ { versioned.version.version,
			                                     versioned.version.sub,
			                                     versioned.mutation.type,
			                                     toCrustacean(versioned.mutation.param1),
			                                     toCrustacean(versioned.mutation.param2) },
			                                   versioned.mutation.totalSize() });
		               }
		               page.shipment = { toCrustacean(req.asset), req.msgIndex,   changes.data(),
			                             changes.size(),          req.batchIndex, req.isRangeFile };
	               },
	               [&](const RestoreVersionBatchRequest& req) {
		               page.batch = req.batchIndex;
		               page.reply = toCommonReply(req.reply, applier);
	               },
	               [&](const RestoreUpdateRateRequest& req) {
		               page.batch = req.batchIndex;
		               page.megabytes = req.writeMB;
		               page.reply = toReply(req.reply, [applier](double remaining) {
			               return RestoreUpdateRateReply(applier, remaining);
		               });
	               },
	               [&](const RestoreFinishRequest& req) {
		               page.terminates = req.terminate;
		               page.reply = toCommonReply(req.reply, applier);
	               } },
	           request);
	return page;
}

extern "C" {
CrustaceanApplierKnobs crustacean_applier_knobs() {
	return {};
}
CrustaceanOperation* crustacean_applier_next(const RestoreApplierInterface* applier) {
	return nextLetter<CrustaceanApplierLetter>(applier->heartbeat,
	                                           applier->sendMutationVector,
	                                           applier->applyToDB,
	                                           applier->updateRate,
	                                           applier->initVersionBatch,
	                                           applier->finishRestore);
}
CrustaceanApplierPage crustacean_applier_open(const RestoreApplierInterface* applier, CrustaceanApplierLetter* letter) {
	return letter->open(applier->id());
}
void crustacean_applier_letter_drop(CrustaceanApplierLetter* letter) {
	delete letter;
}
void crustacean_applier_drop(RestoreApplierInterface* applier) {
	delete applier;
}
}
