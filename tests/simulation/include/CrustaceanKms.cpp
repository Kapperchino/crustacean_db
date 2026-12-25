#include "CrustaceanKms.h"
#include "CrustaceanKeys.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/BlobMetadataUtils.h"
#include "fdbclient/SimKmsVault.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"

struct CrustaceanCipherVaultKey {
	uint64_t id;
	CrustaceanKey secret;
	uint32_t check;
	int32_t found;
};

namespace {

CrustaceanCipherVaultKey toVaultKey(Reference<SimKmsVaultKeyCtx> key) {
	return key.isValid() ? CrustaceanCipherVaultKey{ key->id, toCrustacean(key->key), key->kcv, 1 } : CrustaceanCipherVaultKey{};
}

} // namespace

extern "C" {

uint64_t crustacean_simulated_kms_serve(KmsConnectorInterface*, CrustaceanCipherId, int64_t lifetime, CrustaceanCompletion);

void crustacean_kms_drop(KmsConnectorInterface* clients) {
	delete clients;
}
CrustaceanOperation* crustacean_kms_next(const KmsConnectorInterface* clients) {
	return nextLetter<CrustaceanCipherInquiry>(clients->ekLookupByIds, clients->ekLookupByDomainIds, clients->blobMetadataReq);
}
CrustaceanCipherVaultKey crustacean_kms_key(uint64_t key) {
	return toVaultKey(SimKmsVault::getByBaseCipherId(key));
}
CrustaceanCipherVaultKey crustacean_kms_key_of(int64_t domain) {
	return toVaultKey(SimKmsVault::getByDomainId(domain));
}
CrustaceanCipherMetadataList* crustacean_kms_invent_metadata(int64_t domain) {
	Standalone<VectorRef<BlobMetadataDetailsRef>> details;
	auto invented = createRandomTestBlobMetadata(SERVER_KNOBS->BG_URL, domain);
	details.push_back_deep(details.arena(), invented);
	return new CrustaceanCipherMetadataList(details);
}
int32_t crustacean_kms_hurried() {
	return g_simulator->speedUpSimulation;
}
}

Future<Void> crustaceanSimulatedKms(const KmsConnectorInterface& clients) {
	TraceEvent("SimEncryptKmsProxyInit", clients.id()).detail("MaxEncryptKeys", SERVER_KNOBS->SIM_KMS_MAX_KEYS);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_simulated_kms_serve(new KmsConnectorInterface(clients),
		                                      toCipherId(clients.id()),
		                                      FLOW_KNOBS->ENCRYPT_CIPHER_KEY_CACHE_TTL,
		                                      completion);
	});
}
