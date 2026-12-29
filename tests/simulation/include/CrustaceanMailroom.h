#pragma once
#include "CrustaceanFlow.h"
#include <tuple>

template <class Letter, class... Requests>
class CrustaceanMailroom final : public CrustaceanOperation {
public:
	explicit CrustaceanMailroom(FutureStream<Requests>... streams) : slots(Slot<Requests>{ this, streams }...) {
		std::apply([place = size_t(0)](auto&... slot) mutable { ((slot.place = place++), ...); }, slots);
	}
	~CrustaceanMailroom() override {
		if (waker) {
			close();
			crustacean_waker_drop(waker);
		}
		delete letter;
	}

	CrustaceanOutcome outcome() override {
		std::apply([](auto&... slot) { (slot.collect() || ...); }, slots);
		if (problem.isValid()) {
			return failed(problem);
		}
		if (!letter) {
			return { 0, CrustaceanState::Pending, 0, 0 };
		}
		return { reinterpret_cast<uint64_t>(std::exchange(letter, nullptr)), CrustaceanState::Ready, 0, 0 };
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			std::apply([](auto&... slot) { (FutureStream(slot.stream).addCallbackAndClear(&slot), ...); }, slots);
		}
	}

private:
	template <class Request>
	struct Slot final : SingleCallback<Request> {
		Slot(CrustaceanMailroom* room, FutureStream<Request> stream) : room(room), stream(stream) {}

		bool collect() {
			if (room->letter || room->problem.isValid()) {
				return true;
			}
			if (!stream.isReady()) {
				return false;
			}
			if (stream.isError()) {
				room->problem = stream.getError();
			} else {
				room->letter = written(stream.pop());
			}
			return true;
		}

		template <class Received>
		Letter* written(Received&& request) const {
			if constexpr (std::is_constructible_v<Letter, size_t, Received>) {
				return new Letter(place, std::forward<Received>(request));
			} else {
				return new Letter(std::forward<Received>(request));
			}
		}

		void fire(const Request& request) override { room->receive(written(request)); }
		void fire(Request&& request) override { room->receive(written(std::move(request))); }
		void error(Error error) override {
			room->problem = error;
			room->wake();
		}

		CrustaceanMailroom* room;
		FutureStream<Request> stream;
		size_t place = 0;
	};

	void receive(Letter* received) {
		letter = received;
		wake();
	}

	void wake() {
		close();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	void close() {
		std::apply([](auto&... slot) { (slot.remove(), ...); }, slots);
	}

	std::tuple<Slot<Requests>...> slots;
	Letter* letter = nullptr;
	Error problem;
	CrustaceanWaker* waker = nullptr;
};

template <class Letter, class... Requests>
CrustaceanOperation* nextLetter(const RequestStream<Requests>&... streams) {
	return new CrustaceanMailroom<Letter, Requests...>(streams.getFuture()...);
}
