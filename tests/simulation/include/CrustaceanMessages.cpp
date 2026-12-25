#include "CrustaceanMessages.h"

struct CrustaceanEnvelope {
	Standalone<StringRef>* contents;
	CrustaceanResponder* reply;
};

extern "C" {

CrustaceanEnvelope crustacean_message_open(CrustaceanLetter* message) {
	CrustaceanEnvelope envelope{ new Standalone<StringRef>(message->contents), message->reply };
	delete message;
	return envelope;
}
void crustacean_reply_send(CrustaceanResponder* reply, CrustaceanKey answer) {
	reply->send(toRef(answer));
}
void crustacean_reply_fail(CrustaceanResponder* reply, CrustaceanOutcome outcome) {
	reply->fail(toError(outcome));
}
void crustacean_reply_drop(CrustaceanResponder* reply) {
	delete reply;
}
}
