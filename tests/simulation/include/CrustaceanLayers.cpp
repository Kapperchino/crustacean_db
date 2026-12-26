#include "CrustaceanLayers.h"
#include "CrustaceanMarks.h"

extern "C" {
void crustacean_layers_merge(CrustaceanKey question, uint64_t horizon, CrustaceanCollector<CrustaceanKey>);
void crustacean_layers_clean(CrustaceanKey question, uint64_t horizon, CrustaceanCollector<CrustaceanKey>);
void crustacean_layers_report_versions(CrustaceanKey question, CrustaceanCollector<CrustaceanKey>);
}

namespace {

constexpr int32_t UNSIGNED = 7;

void writeText(BinaryWriter& writer, const std::string& text) {
	writer << StringRef(text);
}

void writeObject(BinaryWriter& writer, const json_spirit::mObject& object);

void writeValue(BinaryWriter& writer, const json_spirit::mValue& value) {
	if (value.type() == json_spirit::obj_type) {
		writeObject(writer, value.get_obj());
		return;
	}
	writer << (value.is_uint64() ? UNSIGNED : int32_t(value.type()));
	switch (value.type()) {
	case json_spirit::array_type:
		writer << int32_t(value.get_array().size());
		for (const auto& item : value.get_array()) {
			writeValue(writer, item);
		}
		break;
	case json_spirit::str_type:
		writeText(writer, value.get_str());
		break;
	case json_spirit::bool_type:
		writer << value.get_bool();
		break;
	case json_spirit::int_type:
		writer << value.get_int64();
		break;
	case json_spirit::real_type:
		writer << value.get_real();
		break;
	default:
		break;
	}
}

void writeObject(BinaryWriter& writer, const json_spirit::mObject& object) {
	writer << int32_t(json_spirit::obj_type) << int32_t(object.size());
	for (const auto& [name, value] : object) {
		writeText(writer, name);
		writeValue(writer, value);
	}
}

template <class T>
T readPlain(BinaryReader& reader) {
	T value;
	reader >> value;
	return value;
}

std::string readText(BinaryReader& reader) {
	return readPlain<Value>(reader).toString();
}

json_spirit::mValue readValue(BinaryReader& reader) {
	int32_t kind = readPlain<int32_t>(reader);
	switch (kind) {
	case json_spirit::obj_type: {
		json_spirit::mObject object;
		for (int32_t left = readPlain<int32_t>(reader); left > 0; left--) {
			std::string name = readText(reader);
			object[name] = readValue(reader);
		}
		return object;
	}
	case json_spirit::array_type: {
		json_spirit::mArray array;
		for (int32_t left = readPlain<int32_t>(reader); left > 0; left--) {
			array.push_back(readValue(reader));
		}
		return array;
	}
	case json_spirit::str_type:
		return readText(reader);
	case json_spirit::bool_type:
		return readPlain<bool>(reader);
	case json_spirit::int_type:
		return readPlain<int64_t>(reader);
	case json_spirit::real_type:
		return readPlain<double>(reader);
	case UNSIGNED:
		return readPlain<uint64_t>(reader);
	default:
		return json_spirit::mValue();
	}
}

using Consult = void (*)(CrustaceanKey, uint64_t, CrustaceanCollector<CrustaceanKey>);

json_spirit::mObject consulted(BinaryWriter& writer, Consult consult) {
	Value question = writer.toValue();
	json_spirit::mObject answer;
	consult(toCrustacean(question),
	        JSONDoc::expires_reference_version,
	        { &answer, [](void* answer, CrustaceanKey bytes) {
		         BinaryReader reader(toRef(bytes), AssumeVersion(defaultProtocolVersion));
		         *static_cast<json_spirit::mObject*>(answer) = readValue(reader).get_obj();
	         } });
	return answer;
}

} // namespace

Value crustaceanWire(const json_spirit::mObject& document) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writeObject(writer, document);
	return writer.toValue();
}

json_spirit::mObject crustaceanUnwire(StringRef wire) {
	BinaryReader reader(wire, AssumeVersion(defaultProtocolVersion));
	return readValue(reader).get_obj();
}

json_spirit::mObject crustaceanMerged(const json_spirit::mObject& target, const json_spirit::mObject& source) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writeObject(writer, target);
	writeObject(writer, source);
	return consulted(writer, crustacean_layers_merge);
}

json_spirit::mObject crustaceanCleaned(const json_spirit::mObject& document) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writeObject(writer, document);
	return consulted(writer, crustacean_layers_clean);
}

json_spirit::mObject CrustaceanVersionsReport::document() const {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writer << phase << failure;
	writeText(writer, record);
	writer << int32_t(protocol.present());
	if (protocol.present()) {
		writer << protocol.get();
	}
	writer << int32_t(clients.size());
	for (const auto& client : clients) {
		writer << client.protocol;
		writeText(writer, client.release);
		writer << client.thread;
	}
	writeValue(writer, database.present() ? json_spirit::mValue(database.get()) : json_spirit::mValue());
	writer << databaseFailure;
	return consulted(writer, [](CrustaceanKey question, uint64_t, CrustaceanCollector<CrustaceanKey> answer) {
		crustacean_layers_report_versions(question, answer);
	});
}

#ifdef CRUSTACEAN_SHADOW
namespace {

template <class T>
T pick(const std::vector<T>& choices) {
	return choices[deterministicRandom()->randomInt(0, choices.size())];
}

json_spirit::mValue anyValue(int depth);

json_spirit::mObject anyObject(int depth) {
	json_spirit::mObject object;
	for (int left = deterministicRandom()->randomInt(0, 5); left > 0; left--) {
		object[pick<std::string>({ "a", "b", "c", "d", "ERROR", "timestamp", "version" })] = anyValue(depth);
	}
	return object;
}

json_spirit::mObject anyOperation(int depth) {
	json_spirit::mObject object;
	object[pick<std::string>({ "$latest",
	                           "$last",
	                           "$expires",
	                           "$count_keys",
	                           "$max",
	                           "$min",
	                           "$sum",
	                           "$and",
	                           "$or",
	                           "$strange" })] = anyValue(depth);
	if (deterministicRandom()->coinflip()) {
		object["timestamp"] = deterministicRandom()->random01() * 10;
	}
	if (deterministicRandom()->coinflip()) {
		object["version"] = deterministicRandom()->randomInt(-1, 8);
	}
	return object;
}

json_spirit::mValue anyValue(int depth) {
	int kind = deterministicRandom()->randomInt(depth > 0 ? 0 : 5, 12);
	switch (kind) {
	case 0:
		return anyObject(depth - 1);
	case 1:
	case 2:
	case 3:
		return anyOperation(depth - 1);
	case 4:
		return json_spirit::mArray{ anyValue(depth - 1), anyValue(depth - 1) };
	case 5:
		return json_spirit::mValue();
	case 6:
		return deterministicRandom()->coinflip();
	case 7:
		return pick<std::string>({ "", "x", "yy", "\xff" });
	case 8:
		return pick<uint64_t>({ 0, 3, std::numeric_limits<uint64_t>::max() });
	case 9:
		return pick<double>({ 0.0, -0.0, 2.5, 3.0, -1e300 });
	default:
		return pick<int64_t>({ 0, 1, 3, -2, 1LL << 61 });
	}
}

} // namespace

json_spirit::mObject crustaceanLayers() {
	return anyObject(4);
}
#endif
