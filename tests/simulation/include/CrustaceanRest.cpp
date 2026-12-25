#include "CrustaceanRest.h"
#include "CrustaceanKeys.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/BlobCipher.h"
#include "fdbclient/RESTClient.h"
#include "fdbserver/Knobs.h"
#include "flow/IAsyncFile.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanRestPort {
	KmsConnectorInterface clients;
	RESTClient client;
};

struct CrustaceanRestPolicy {
	CrustaceanKey urlsFile, tokens, knownKeysEndpoint, latestKeysEndpoint, metadataEndpoint;
	int64_t tokenLimit, tokensLimit, longestKey;
	double renewalInterval;
	int32_t fromFiles, stripsNewlines, renews;
	int32_t keyVersion, newestKeyVersion, metadataVersion, newestMetadataVersion;
};

struct CrustaceanRestResponse {
	int64_t status;
	CrustaceanKey content;
};

struct CrustaceanRestUrl {
	CrustaceanKey address;
	uint64_t requests, failedResponses, malformedResponses;
};

struct CrustaceanRestToken {
	CrustaceanKey name, value, path;
	double readAt;
};

namespace {

CrustaceanKey toBytes(const std::string& text) {
	return toCrustacean(StringRef(text));
}

CrustaceanRestResponse toResponse(const HTTP::IncomingResponse& response) {
	return { response.code, toBytes(response.data.content) };
}

template <class T>
using Visit = void (*)(void*, T);

template <class T, class Take>
void relay(void* take, T item) {
	(*static_cast<Take*>(take))(item);
}

} // namespace

uint64_t encode(const Reference<HTTP::IncomingResponse>& response) {
	return reinterpret_cast<uint64_t>(Reference<HTTP::IncomingResponse>(response).extractPtr());
}

extern "C" {

CrustaceanRestConnector* crustacean_rest_open(CrustaceanRestPort*, CrustaceanCipherId);
void crustacean_rest_close(CrustaceanRestConnector*);
uint64_t crustacean_rest_serve(CrustaceanRestPort*, CrustaceanCipherId, CrustaceanCompletion);
uint64_t crustacean_rest_discover(CrustaceanRestConnector*, CrustaceanKey path, CrustaceanCompletion);
uint64_t crustacean_rest_procure(CrustaceanRestConnector*, CrustaceanKey details, CrustaceanCompletion);
void crustacean_rest_letter(CrustaceanRestConnector*,
                            const CrustaceanCipherInquiry*,
                            int32_t refresh,
                            void* context,
                            Visit<CrustaceanKey>);
CrustaceanOutcome crustacean_rest_read_grants(CrustaceanRestConnector*,
                                              CrustaceanRestResponse,
                                              void* context,
                                              Visit<CrustaceanCipherItems<CrustaceanCipherGrant>>);
CrustaceanOutcome crustacean_rest_read_metadata(CrustaceanRestConnector*,
                                                CrustaceanRestResponse,
                                                void* context,
                                                Visit<CrustaceanCipherItems<CrustaceanCipherMetadata>>);
void crustacean_rest_urls(CrustaceanRestConnector*, void* context, Visit<CrustaceanRestUrl>);
void crustacean_rest_tokens(CrustaceanRestConnector*, void* context, Visit<CrustaceanRestToken>);

void crustacean_rest_port_drop(CrustaceanRestPort* port) {
	delete port;
}
CrustaceanOperation* crustacean_rest_port_next(const CrustaceanRestPort* port) {
	return nextLetter<CrustaceanCipherInquiry>(
	    port->clients.ekLookupByIds, port->clients.ekLookupByDomainIds, port->clients.blobMetadataReq);
}
CrustaceanRestPolicy crustacean_rest_port_policy() {
	return { toBytes(SERVER_KNOBS->REST_KMS_CONNECTOR_DISCOVER_KMS_URL_FILE),
		     toBytes(SERVER_KNOBS->REST_KMS_CONNECTOR_VALIDATION_TOKEN_DETAILS),
		     toBytes(SERVER_KNOBS->REST_KMS_CONNECTOR_GET_ENCRYPTION_KEYS_ENDPOINT),
		     toBytes(SERVER_KNOBS->REST_KMS_CONNECTOR_GET_LATEST_ENCRYPTION_KEYS_ENDPOINT),
		     toBytes(SERVER_KNOBS->REST_KMS_CONNECTOR_GET_BLOB_METADATA_ENDPOINT),
		     SERVER_KNOBS->REST_KMS_CONNECTOR_VALIDATION_TOKEN_MAX_SIZE,
		     SERVER_KNOBS->REST_KMS_CONNECTOR_VALIDATION_TOKENS_MAX_PAYLOAD_SIZE,
		     MAX_BASE_CIPHER_LEN,
		     double(SERVER_KNOBS->REST_KMS_CONNECTOR_REFRESH_KMS_URLS_INTERVAL_SEC),
		     SERVER_KNOBS->REST_KMS_CONNECTOR_VALIDATION_TOKEN_MODE == "file",
		     SERVER_KNOBS->REST_KMS_CONNECTOR_REMOVE_TRAILING_NEWLINE,
		     SERVER_KNOBS->REST_KMS_CONNECTOR_REFRESH_KMS_URLS,
		     SERVER_KNOBS->REST_KMS_CURRENT_CIPHER_REQUEST_VERSION,
		     SERVER_KNOBS->REST_KMS_MAX_CIPHER_REQUEST_VERSION,
		     SERVER_KNOBS->REST_KMS_CURRENT_BLOB_METADATA_REQUEST_VERSION,
		     SERVER_KNOBS->REST_KMS_MAX_BLOB_METADATA_REQUEST_VERSION };
}
int32_t crustacean_rest_port_log_level() {
	return FLOW_KNOBS->REST_LOG_LEVEL;
}
int32_t crustacean_rest_port_presence(CrustaceanKey path) {
	return fileExists(toRef(path).toString());
}
CrustaceanOperation* crustacean_rest_port_open(CrustaceanKey path) {
	return awaited(guarded([&] {
		return IAsyncFileSystem::filesystem()->open(
		    toRef(path).toString(),
		    IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED,
		    0644);
	}));
}
CrustaceanOperation* crustacean_rest_port_read(IAsyncFile* raw, int64_t bytes) {
	auto file = Reference<IAsyncFile>::addRef(raw);
	Standalone<StringRef> contents = makeString(bytes);
	return awaited(map(guarded([&] { return file->read(mutateString(contents), bytes, 0); }), [file, contents](int length) {
		return Standalone<StringRef>(contents.substr(0, length), contents.arena());
	}));
}
CrustaceanOperation* crustacean_rest_port_post(CrustaceanRestPort* port, CrustaceanKey url, CrustaceanKey body) {
	HTTP::Headers headers;
	headers["Content-type"] = "application/json";
	headers["Accept"] = "application/json";
	return awaited(
	    guarded([&] { return port->client.doPost(toRef(url).toString(), toRef(body).toString(), headers); }));
}
CrustaceanRestResponse crustacean_rest_response_view(const HTTP::IncomingResponse* response) {
	return toResponse(*response);
}
void crustacean_rest_response_drop(HTTP::IncomingResponse* response) {
	response->delref();
}
}

RESTKmsConnectorCtx::RESTKmsConnectorCtx()
  : uid(deterministicRandom()->randomUniqueID()),
    connector(crustacean_rest_open(new CrustaceanRestPort(), toCipherId(uid))) {}

RESTKmsConnectorCtx::~RESTKmsConnectorCtx() {
	crustacean_rest_close(connector);
}

void RESTKmsConnectorCtx::observe() {
	kmsUrlHeap = {};
	validationTokens.clear();
	crustacean_rest_urls(connector, this, [](void* context, CrustaceanRestUrl url) {
		static_cast<RESTKmsConnectorCtx*>(context)->kmsUrlHeap.push(std::make_shared<KmsUrlCtx>(KmsUrlCtx{
		    toRef(url.address).toString(), url.requests, url.failedResponses, url.malformedResponses }));
	});
	crustacean_rest_tokens(connector, this, [](void* context, CrustaceanRestToken token) {
		std::string name = toRef(token.name).toString();
		static_cast<RESTKmsConnectorCtx*>(context)->validationTokens.emplace(
		    name,
		    ValidationTokenCtx{ name,
		                        toRef(token.value).toString(),
		                        ValidationTokenSource::VALIDATION_TOKEN_SOURCE_FILE,
		                        toRef(token.path).toString(),
		                        token.readAt });
	});
}

namespace {

Future<Void> observed(Reference<RESTKmsConnectorCtx> context, Future<Void> work) {
	return map(work, [context](Void) mutable {
		context->observe();
		return Void();
	});
}

StringRef letter(const RESTKmsConnectorCtx& context, CrustaceanCipherInquiry::Request request, bool refresh, Arena& arena) {
	StringRef body;
	auto take = [&](CrustaceanKey bytes) { body = StringRef(arena, toRef(bytes)); };
	auto inquiry = new CrustaceanCipherInquiry(std::move(request));
	crustacean_rest_letter(context.connector, inquiry, refresh, &take, relay<CrustaceanKey, decltype(take)>);
	return body;
}

} // namespace

Future<Void> parseDiscoverKmsUrlFile(Reference<RESTKmsConnectorCtx> context, std::string filename) {
	return observed(context, CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rest_discover(context->connector, toBytes(filename), completion);
	}));
}

Future<Void> procureValidationTokensFromFiles(Reference<RESTKmsConnectorCtx> context, std::string details) {
	return observed(context, CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rest_procure(context->connector, toBytes(details), completion);
	}));
}

StringRef getEncryptKeysByKeyIdsRequestBody(Reference<RESTKmsConnectorCtx> context,
                                            const KmsConnLookupEKsByKeyIdsReq& request,
                                            bool refreshKmsUrls,
                                            Arena& arena) {
	return letter(*context, request, refreshKmsUrls, arena);
}

StringRef getEncryptKeysByDomainIdsRequestBody(Reference<RESTKmsConnectorCtx> context,
                                               const KmsConnLookupEKsByDomainIdsReq& request,
                                               bool refreshKmsUrls,
                                               Arena& arena) {
	return letter(*context, request, refreshKmsUrls, arena);
}

StringRef getBlobMetadataRequestBody(Reference<RESTKmsConnectorCtx> context,
                                     KmsConnBlobMetadataReq& request,
                                     bool refreshKmsUrls) {
	return letter(*context, request, refreshKmsUrls, request.arena);
}

Standalone<VectorRef<EncryptCipherKeyDetailsRef>> parseEncryptCipherResponse(
    Reference<RESTKmsConnectorCtx> context,
    Reference<HTTP::IncomingResponse> response) {
	Standalone<VectorRef<EncryptCipherKeyDetailsRef>> details;
	auto take = [&](CrustaceanCipherItems<CrustaceanCipherGrant> grants) { details = toDetails(grants); };
	demand(crustacean_rest_read_grants(context->connector,
	                                  toResponse(*response),
	                                  &take,
	                                  relay<CrustaceanCipherItems<CrustaceanCipherGrant>, decltype(take)>));
	context->observe();
	return details;
}

Standalone<VectorRef<BlobMetadataDetailsRef>> parseBlobMetadataResponse(Reference<RESTKmsConnectorCtx> context,
                                                                        Reference<HTTP::IncomingResponse> response) {
	Standalone<VectorRef<BlobMetadataDetailsRef>> details;
	auto take = [&](CrustaceanCipherItems<CrustaceanCipherMetadata> items) { details = toDetails(items); };
	demand(crustacean_rest_read_metadata(context->connector,
	                                    toResponse(*response),
	                                    &take,
	                                    relay<CrustaceanCipherItems<CrustaceanCipherMetadata>, decltype(take)>));
	context->observe();
	return details;
}

Future<Void> crustaceanRestKms(const KmsConnectorInterface& clients) {
	auto port = new CrustaceanRestPort{ clients };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rest_serve(port, toCipherId(clients.id()), completion);
	});
}
