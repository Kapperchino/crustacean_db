#pragma once
#include "CrustaceanFlow.h"
#include "fdbrpc/fdbrpc.h"

struct CrustaceanCoordinationId {
	uint64_t first, second;
};

struct CrustaceanMembers {
	const size_t* first;
	size_t count;
};

struct CrustaceanDoors {
	CrustaceanOperation* const* first;
	size_t count;
};

inline UID toUID(const CrustaceanCoordinationId& identity) {
	return UID(identity.first, identity.second);
}
inline CrustaceanCoordinationId toIdentity(const UID& id) {
	return { id.first(), id.second() };
}

template <class T>
struct CrustaceanAnswerOf {
	static T from(BinaryReader& reader) {
		T answer;
		if constexpr (!std::is_empty_v<T>) {
			reader >> answer;
		}
		return answer;
	}
};

class CrustaceanResponder : NonCopyable {
public:
	virtual ~CrustaceanResponder() {}
	virtual void send(StringRef answer) = 0;
	virtual void fail(Error) = 0;
};

template <class T>
class CrustaceanReplyTo final : public CrustaceanResponder {
public:
	explicit CrustaceanReplyTo(const ReplyPromise<T>& promise) : promise(promise) {}
	void send(StringRef answer) override {
		BinaryReader reader(answer, AssumeVersion(defaultProtocolVersion));
		promise.send(CrustaceanAnswerOf<T>::from(reader));
	}
	void fail(Error error) override { promise.sendError(error); }

private:
	ReplyPromise<T> promise;
};

template <class T>
CrustaceanResponder* replyTo(const ReplyPromise<T>& promise) {
	return new CrustaceanReplyTo<T>(promise);
}

struct CrustaceanLetter {
	Standalone<StringRef> contents;
	CrustaceanResponder* reply;
};

template <class... Fields>
Standalone<StringRef> toContents(const Fields&... fields) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	(writer << ... << fields);
	return writer.toValue();
}

template <class T, class Translate>
class CrustaceanListener final : public CrustaceanOperation, SingleCallback<T>, NonCopyable {
public:
	CrustaceanListener(FutureStream<T> stream, Translate translate) : stream(stream), translate(translate) {}
	~CrustaceanListener() override { CrustaceanListener::rest(); }

	CrustaceanOutcome outcome() override {
		if (arrived.present()) {
			return deliver(std::exchange(arrived, Optional<T>()).get());
		}
		if (!stream.isReady()) {
			return { 0, CrustaceanState::Pending, 0, 0 };
		}
		if (stream.isError()) {
			return failed(stream.getError());
		}
		return deliver(stream.pop());
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			FutureStream<T>(stream).addCallbackAndClear(this);
		}
	}

	void rest() override {
		if (waker) {
			SingleCallback<T>::remove();
			crustacean_waker_drop(std::exchange(waker, nullptr));
		}
	}

	void fire(const T& message) override { arrive(T(message)); }
	void fire(T&& message) override { arrive(std::move(message)); }
	void error(Error) override { wake(); }

private:
	CrustaceanOutcome deliver(const T& message) const {
		return attempted([&]() { return new CrustaceanLetter(translate(message)); });
	}
	void arrive(T&& message) {
		arrived = std::move(message);
		wake();
	}
	void wake() {
		SingleCallback<T>::remove();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	FutureStream<T> stream;
	Translate translate;
	Optional<T> arrived;
	CrustaceanWaker* waker = nullptr;
};

template <class T, class Translate>
CrustaceanOperation* toListener(FutureStream<T> stream, Translate translate) {
	return new CrustaceanListener<T, Translate>(stream, translate);
}
