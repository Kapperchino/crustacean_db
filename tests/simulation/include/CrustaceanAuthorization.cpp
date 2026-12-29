#include "CrustaceanAuthorization.h"
#include "CrustaceanAddress.h"
#include "CrustaceanBlobItems.h"
#include "fdbrpc/Base64Decode.h"
#include "fdbrpc/Base64Encode.h"
#include "fdbrpc/FlowTransport.h"
#include "flow/AutoCPointer.h"
#include <cstring>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/x509.h>

enum class CrustaceanTranscript : int32_t { Standard, Link };
enum class CrustaceanAudited : int32_t { Refusal, Usage };
struct CrustaceanNamedKey {
	CrustaceanKey name, encoded;
	int32_t secret;
};
struct CrustaceanSignatureAnswer {
	int32_t code, genuine;
};

extern "C" {
int32_t crustacean_transcript_encode(CrustaceanTranscript, CrustaceanKey plain, uint8_t* code);
int32_t crustacean_transcript_decode(CrustaceanTranscript, CrustaceanKey code, uint8_t* plain);
int32_t crustacean_transcript_encoded_length(CrustaceanTranscript, int32_t plain);
int32_t crustacean_transcript_decoded_length(CrustaceanTranscript, int32_t code);
int32_t crustacean_authority_read(CrustaceanKey text, CrustaceanBlobItems<CrustaceanKey> uses, CrustaceanCollector<CrustaceanNamedKey>);

CrustaceanAddress crustacean_authority_peer() {
	return toCrustacean(FlowTransport::transport().currentDeliveryPeerAddress());
}
PublicKey* crustacean_authority_key(CrustaceanKey name) {
	const Optional<PublicKey> key = FlowTransport::transport().getPublicKeyByName(toRef(name));
	return key.present() ? new PublicKey(key.get()) : nullptr;
}
void crustacean_authority_key_drop(PublicKey* key) {
	delete key;
}
int32_t crustacean_authority_key_family(const PublicKey* key) {
	return int32_t(key->algorithm());
}
CrustaceanSignatureAnswer crustacean_authority_key_verify(const PublicKey* key,
                                                          CrustaceanKey input,
                                                          CrustaceanKey signature) {
	try {
		return { error_code_success, key->verify(toRef(input), toRef(signature), *::EVP_sha256()) };
	} catch (Error& error) {
		return { error.code(), 0 };
	}
}
double crustacean_authority_auditing() {
	return FLOW_KNOBS->AUDIT_LOGGING_ENABLED ? FLOW_KNOBS->AUDIT_TIME_WINDOW : -1;
}
TraceEvent* crustacean_authority_audit(CrustaceanAudited kind) {
	switch (kind) {
	case CrustaceanAudited::Refusal:
		return new TraceEvent(SevWarn, "InvalidToken"_audit);
	case CrustaceanAudited::Usage:
		return new TraceEvent("AuditTokenUsed"_audit);
	}
	UNREACHABLE();
}
int32_t crustacean_authority_check(int32_t secret, CrustaceanKey encoded, CrustaceanCollector<CrustaceanKey> explain) {
	const uint8_t* contents = encoded.first;
	const auto key = AutoCPointer(secret ? ::d2i_AutoPrivateKey(nullptr, &contents, encoded.count)
	                                     : ::d2i_PUBKEY(nullptr, &contents, encoded.count),
	                              &::EVP_PKEY_free);
	if (!key) {
		char text[256]{};
		if (const auto error = ::ERR_get_error()) {
			::ERR_error_string_n(error, text, sizeof(text));
		}
		::ERR_clear_error();
		explain({ reinterpret_cast<const uint8_t*>(text), strlen(text) });
	}
	return bool(key);
}
}

Optional<JsonWebKeySet> crustaceanReadKeys(StringRef text, VectorRef<StringRef> uses) {
	std::vector<CrustaceanKey> allowed;
	for (const StringRef& use : uses) {
		allowed.push_back(toCrustacean(use));
	}
	JsonWebKeySet set;
	const auto collect = [](void* keys, CrustaceanNamedKey key) {
		const StringRef encoded = toRef(key.encoded);
		const PublicOrPrivateKey opened = key.secret ? PublicOrPrivateKey(PrivateKey(DerEncoded{}, encoded))
		                                             : PublicOrPrivateKey(PublicKey(DerEncoded{}, encoded));
		static_cast<JsonWebKeySet::KeyMap*>(keys)->emplace(toRef(key.name), opened);
	};
	const bool sound = crustacean_authority_read(toCrustacean(text), toItems(allowed), { &set.keys, collect });
	return sound ? Optional<JsonWebKeySet>(set) : Optional<JsonWebKeySet>();
}

namespace {

StringRef encoded(CrustaceanTranscript transcript, Arena& arena, StringRef plain) {
	const int length = crustacean_transcript_encoded_length(transcript, plain.size());
	uint8_t* code = new (arena) uint8_t[length];
	return StringRef(code, crustacean_transcript_encode(transcript, toCrustacean(plain), code));
}

Optional<StringRef> decoded(CrustaceanTranscript transcript, Arena& arena, StringRef code) {
	uint8_t* plain = new (arena) uint8_t[code.size()];
	const int length = crustacean_transcript_decode(transcript, toCrustacean(code), plain);
	return length < 0 ? Optional<StringRef>() : Optional<StringRef>(StringRef(plain, length));
}

CrustaceanKey text(const uint8_t* first, int length) {
	return { first, size_t(length) };
}

}

namespace base64 {

int encode(const uint8_t* __restrict plain, int length, uint8_t* __restrict code) noexcept {
	return crustacean_transcript_encode(CrustaceanTranscript::Standard, text(plain, length), code);
}
int encodedLength(int length) noexcept {
	return crustacean_transcript_encoded_length(CrustaceanTranscript::Standard, length);
}
StringRef encode(Arena& arena, StringRef plain) {
	return encoded(CrustaceanTranscript::Standard, arena, plain);
}
int decode(const uint8_t* __restrict code, const int length, uint8_t* __restrict plain) noexcept {
	return crustacean_transcript_decode(CrustaceanTranscript::Standard, text(code, length), plain);
}
int decodedLength(int length) noexcept {
	return crustacean_transcript_decoded_length(CrustaceanTranscript::Standard, length);
}
Optional<StringRef> decode(Arena& arena, StringRef code) {
	return decoded(CrustaceanTranscript::Standard, arena, code);
}

namespace url {

int encode(const uint8_t* __restrict plain, int length, uint8_t* __restrict code) noexcept {
	return crustacean_transcript_encode(CrustaceanTranscript::Link, text(plain, length), code);
}
int encodedLength(int length) noexcept {
	return crustacean_transcript_encoded_length(CrustaceanTranscript::Link, length);
}
StringRef encode(Arena& arena, StringRef plain) {
	return encoded(CrustaceanTranscript::Link, arena, plain);
}
int decode(const uint8_t* __restrict code, const int length, uint8_t* __restrict plain) noexcept {
	return crustacean_transcript_decode(CrustaceanTranscript::Link, text(code, length), plain);
}
int decodedLength(int length) noexcept {
	return crustacean_transcript_decoded_length(CrustaceanTranscript::Link, length);
}
Optional<StringRef> decode(Arena& arena, StringRef code) {
	return decoded(CrustaceanTranscript::Link, arena, code);
}

}

}
