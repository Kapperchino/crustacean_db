#pragma once
#include "fdbrpc/HTTP.h"
#include "fdbserver/KmsConnectorInterface.h"
#include "flow/flow.h"
#include <memory>
#include <stack>
#include <string>
#include <unordered_map>

struct CrustaceanRestConnector;

struct KmsUrlCtx {
	std::string url;
	uint64_t nRequests, nFailedResponses, nResponseParseFailures;
};

enum class ValidationTokenSource { VALIDATION_TOKEN_SOURCE_FILE };

struct ValidationTokenCtx {
	std::string name, value;
	ValidationTokenSource source;
	Optional<std::string> filePath;
	double readTS;

	double getReadTS() const { return readTS; }
};

struct RESTKmsConnectorCtx : ReferenceCounted<RESTKmsConnectorCtx> {
	RESTKmsConnectorCtx();
	~RESTKmsConnectorCtx();

	void observe();

	const UID uid;
	CrustaceanRestConnector* const connector;
	std::stack<std::shared_ptr<KmsUrlCtx>> kmsUrlHeap;
	std::unordered_map<std::string, ValidationTokenCtx> validationTokens;
};

Future<Void> parseDiscoverKmsUrlFile(Reference<RESTKmsConnectorCtx>, std::string filename);
Future<Void> procureValidationTokensFromFiles(Reference<RESTKmsConnectorCtx>, std::string details);
StringRef getEncryptKeysByKeyIdsRequestBody(Reference<RESTKmsConnectorCtx>,
                                            const KmsConnLookupEKsByKeyIdsReq&,
                                            bool refreshKmsUrls,
                                            Arena&);
StringRef getEncryptKeysByDomainIdsRequestBody(Reference<RESTKmsConnectorCtx>,
                                               const KmsConnLookupEKsByDomainIdsReq&,
                                               bool refreshKmsUrls,
                                               Arena&);
StringRef getBlobMetadataRequestBody(Reference<RESTKmsConnectorCtx>, KmsConnBlobMetadataReq&, bool refreshKmsUrls);
Standalone<VectorRef<EncryptCipherKeyDetailsRef>> parseEncryptCipherResponse(Reference<RESTKmsConnectorCtx>,
                                                                             Reference<HTTP::IncomingResponse>);
Standalone<VectorRef<BlobMetadataDetailsRef>> parseBlobMetadataResponse(Reference<RESTKmsConnectorCtx>,
                                                                        Reference<HTTP::IncomingResponse>);

Future<Void> crustaceanRestKms(const KmsConnectorInterface&);
