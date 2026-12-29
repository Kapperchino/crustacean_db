#pragma once
#include "CrustaceanFlow.h"

template <class T>
const T& crustaceanArrived(const T& arrived) {
	return arrived;
}
template <class T>
const T& crustaceanArrived(const Optional<T>& arrived) {
	return arrived.get();
}

template <class T, class Slot = Optional<T>>
class CrustaceanIncoming final : public CrustaceanOperation, public SingleCallback<T> {
public:
	CrustaceanIncoming(FutureStream<T> stream, Slot& arrived, uint64_t (*describe)(const T&) = [](const T&) -> uint64_t { return 0; })
	  : stream(stream), arrived(arrived), describe(describe) {}
	~CrustaceanIncoming() override {
		if (waker) {
			SingleCallback<T>::remove();
			crustacean_waker_drop(waker);
		}
	}

	CrustaceanOutcome outcome() override {
		if (result.state == CrustaceanState::Pending && stream.isReady()) {
			result = attempted([&] {
				if (stream.isError()) {
					throw stream.getError();
				}
				arrived = stream.pop();
			});
			result.value = result.state == CrustaceanState::Ready ? describe(crustaceanArrived<T>(arrived)) : 0;
		}
		return result;
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			FutureStream<T>(stream).addCallbackAndClear(this);
		}
	}

	void fire(const T& value) override {
		arrived = value;
		settle({ describe(crustaceanArrived<T>(arrived)), CrustaceanState::Ready, 0, 0 });
	}
	void fire(T&& value) override {
		arrived = static_cast<const T&>(value);
		settle({ describe(crustaceanArrived<T>(arrived)), CrustaceanState::Ready, 0, 0 });
	}
	void error(Error error) override { settle(failed(error)); }

private:
	void settle(CrustaceanOutcome settled) {
		result = settled;
		SingleCallback<T>::remove();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	FutureStream<T> stream;
	Slot& arrived;
	uint64_t (*const describe)(const T&);
	CrustaceanOutcome result{ 0, CrustaceanState::Pending, 0, 0 };
	CrustaceanWaker* waker = nullptr;
};
