#pragma once

#include <fstream>
#include <iostream>
#include <map>
#include <string>
#include <vector>

#include "fdbclient/CommitProxyInterface.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbrpc/WellKnownEndpoints.h"
#include "fdbrpc/fdbrpc.h"
#include "flow/IRandom.h"
#include "flow/ObjectSerializer.h"
#include "flow/TLSConfig.actor.h"
#include "flow/network.h"

inline std::map<std::string, std::string> encoded;
inline std::string area;
inline int failures = 0;

inline std::string hex(StringRef bytes) {
	static const char digits[] = "0123456789abcdef";
	std::string text;
	for (uint8_t byte : bytes) {
		text += digits[byte >> 4];
		text += digits[byte & 15];
	}
	return text;
}

inline std::string unhex(std::string const& text) {
	std::string bytes;
	for (size_t at = 0; at + 1 < text.size(); at += 2) {
		bytes += char(std::stoi(text.substr(at, 2), nullptr, 16));
	}
	return bytes;
}

template <class T>
std::string save(T const& message) {
	ObjectWriter writer(AssumeVersion(currentProtocolVersion()));
	writer.serialize(message);
	return hex(writer.toStringRef());
}

template <class T>
std::string saved_again(std::string const& encoded) {
	Standalone<StringRef> bytes = StringRef(unhex(encoded));
	T* loaded = new T();
	ArenaObjectReader reader(bytes.arena(), bytes, AssumeVersion(currentProtocolVersion()));
	reader.deserialize(*loaded);
	return save(*loaded);
}

template <class T>
void visit(std::string const& title, T const& message) {
	std::string name = area + title;
	std::string expected = save(message);
	if (encoded.empty()) {
		std::cout << name << " " << expected << std::endl;
	} else if (!encoded.count(name)) {
		std::cout << "missing " << name << "\n";
		++failures;
	} else {
		std::string actual = saved_again<T>(encoded[name]);
		if (actual == expected) {
			std::cout << "same " << name << "\n";
		} else if (actual == saved_again<T>(expected)) {
			std::cout << "rehashed " << name << "\n";
		} else {
			std::cout << "different " << name << "\n" << expected << "\n" << actual << "\n";
			++failures;
		}
	}
}

template <class T>
void answer(std::string const& name, T const& message) {
	visit(name, ErrorOr<EnsureTable<T>>(EnsureTable<T>(message)));
}

inline UID uid(uint64_t base) {
	return UID(base * 0x0101010101010101, base * 0x1010101010101010 + 7);
}

inline Endpoint endpoint(uint64_t base) {
	return Endpoint(NetworkAddressList{ NetworkAddress(IPAddress(0x7f000001), 4500 + base, true, false), {} },
	                UID(uid(base).first() | 1, uid(base).second()));
}

template <class T>
ReplyPromise<T> reply(uint64_t base) {
	return ReplyPromise<T>(Endpoint(NetworkAddressList{ NetworkAddress(IPAddress(0x7f000001), 1, true, false), {} },
	                                UID(uid(base).first() & ~uint64_t(1), uid(base).second())));
}

inline SpanContext span() {
	return SpanContext(uid(9), 77, TraceFlags::sampled);
}

inline TenantInfo tenant() {
	return TenantInfo(12, Optional<WipedString>(WipedString("token"_sr)));
}

inline ReadOptions options() {
	ReadOptions options(uid(8), ReadType::HIGH, CacheResult::True, Optional<Version>(5));
	options.lockAware = true;
	return options;
}

template <class T>
void stream(std::string const& title, T const& value) {
	std::string name = area + title;
	auto version = AssumeVersion(currentProtocolVersion());
	std::string expected = hex(BinaryWriter::toValue(value, version));
	if (encoded.empty()) {
		std::cout << name << " " << expected << std::endl;
	} else if (!encoded.count(name)) {
		std::cout << "missing " << name << "\n";
		++failures;
	} else {
		Standalone<StringRef> bytes = StringRef(unhex(encoded[name]));
		T loaded = BinaryReader::fromStringRef<T>(bytes, version);
		bool same = encoded[name] == expected && hex(BinaryWriter::toValue(loaded, version)) == expected;
		if constexpr (HasFileIdentifier<T>::value) {
			same = same && save(loaded) == save(value);
		}
		std::cout << (same ? "same " : "different ") << name << "\n";
		failures += same ? 0 : 1;
	}
}

template <class T>
T reload(T const& message) {
	ObjectWriter writer(AssumeVersion(currentProtocolVersion()));
	writer.serialize(message);
	Standalone<StringRef> bytes = writer.toString();
	T loaded;
	ArenaObjectReader reader(bytes.arena(), bytes, AssumeVersion(currentProtocolVersion()));
	reader.deserialize(loaded);
	return loaded;
}

constexpr int sizes[] = { 0, 1, 3 };

template <class F>
void each(std::string const& name, F build) {
	for (int size : sizes) {
		visit(name + "/" + std::to_string(size), build(size));
	}
}

template <class F>
void each_answer(std::string const& name, F build) {
	for (int size : sizes) {
		answer(name + "/" + std::to_string(size), build(size));
	}
}

template <class F>
auto many(int size, F make) {
	std::vector<decltype(make(0))> values;
	for (int index = 0; index < size; ++index) {
		values.push_back(make(index));
	}
	return values;
}

template <class T, class F>
VectorRef<T> packed(Arena& arena, int size, F make) {
	VectorRef<T> values;
	for (int index = 0; index < size; ++index) {
		if constexpr (std::is_constructible_v<T, Arena&, T const&>) {
			values.push_back_deep(arena, make(index));
		} else {
			values.push_back(arena, make(index));
		}
	}
	return values;
}

template <class T, class F>
Standalone<VectorRef<T>> packed(int size, F make) {
	Standalone<VectorRef<T>> values;
	static_cast<VectorRef<T>&>(values) = packed<T>(values.arena(), size, make);
	return values;
}

template <class T>
Optional<T> maybe(int size, T value) {
	return size > 0 ? Optional<T>(value) : Optional<T>();
}

template <class T>
T kept(T value) {
	static std::vector<T> values;
	values.push_back(value);
	return value;
}

inline Standalone<StringRef> text(std::string const& text) {
	return kept(Standalone<StringRef>(StringRef(text)));
}

inline Standalone<StringRef> numbered(std::string const& name, int index) {
	return text(name + std::to_string(index));
}

inline NetworkAddress address(int index) {
	return index % 2 == 0 ? NetworkAddress(IPAddress(0x0a000001 + index), 4600 + index, true, true)
	                      : NetworkAddress(IPAddress::parse("fd00::" + std::to_string(index)).get(),
	                                       4600 + index,
	                                       false,
	                                       false,
	                                       NetworkAddressFromHostname::True);
}

inline Endpoint reachable(int index) {
	NetworkAddress plain(IPAddress::parse("fd00::9").get(), 4700 + index, true, false);
	NetworkAddress secure(IPAddress(0x0a000009), 4800 + index, true, true);
	return Endpoint(NetworkAddressList{ plain, Optional<NetworkAddress>(secure) },
	                UID(uid(40 + index).first() | 1, uid(40 + index).second()));
}

template <class Stream>
void open(Stream& stream, uint64_t base) {
	stream = Stream(endpoint(base));
}

template <class Request>
Request awaiting(Request request, uint64_t base) {
	request.reply = std::decay_t<decltype(request.reply)>(reply<Void>(base).getEndpoint());
	return request;
}

inline LocalityData locality(int size) {
	LocalityData locality;
	for (int index = 0; index < size; ++index) {
		locality.set(numbered("place", index),
		             index == 1 ? Optional<Standalone<StringRef>>()
		                        : Optional<Standalone<StringRef>>(numbered("name", index)));
	}
	return locality;
}

inline KeyRange range(int index) {
	return kept(index == 1 ? KeyRange(KeyRangeRef("key"_sr, "key\x00"_sr))
	                       : KeyRange(KeyRangeRef(numbered("begin", index), numbered("end", index))));
}

inline std::vector<Tag> tags(int size) {
	return many(size, [](int index) { return Tag(index - 5, 300 + index); });
}

inline MutationRef mutation(Arena& arena, int index) {
	switch (index % 3) {
	case 0:
		return MutationRef(arena, MutationRef::SetValue, numbered("key", index), numbered("value", index));
	case 1:
		return MutationRef(arena, MutationRef::ClearRange, "k"_sr, "k\x00"_sr);
	default:
		return MutationRef(arena, MutationRef::AddValue, numbered("counter", index), "1234"_sr);
	}
}

inline VectorRef<MutationRef> mutations(Arena& arena, int size) {
	return packed<MutationRef>(arena, size, [&](int index) { return mutation(arena, index); });
}

inline VectorRef<KeyValueRef> rows(Arena& arena, int size) {
	return packed<KeyValueRef>(
	    arena, size, [](int index) { return KeyValueRef(numbered("key", index), numbered("value", index)); });
}

struct Stage final : FlowReceiver {
	void (*perform)();
	explicit Stage(void (*perform)()) : perform(perform) {}
	bool isPublic() const override { return true; }
	void receive(ArenaObjectReader&) override {
		perform();
		std::cout.flush();
		_exit(failures ? 1 : 0);
	}
};

inline int perform_during_delivery(int argc, char** argv, void (*perform)()) {
	platformInit();
	Error::init();
	setThreadLocalDeterministicRandomSeed(1);
	g_network = newNet2(TLSConfig());
	FlowTransport::createInstance(true, 1, WLTOKEN_RESERVED_COUNT);
	for (int file = 1; file < argc; ++file) {
		std::ifstream lines(argv[file]);
		std::string name, bytes;
		while (lines >> name >> bytes) {
			encoded[name] = bytes;
		}
	}
	Stage* stage = new Stage(perform);
	FlowTransport::transport().sendUnreliable(
	    SerializeSource<Void>(Void()), stage->getEndpoint(TaskPriority::DefaultEndpoint), false);
	g_network->run();
	return 1;
}
