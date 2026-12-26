#include "CrustaceanSchema.h"
#include "CrustaceanFlow.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/Schemas.h"
#include "fdbclient/json_spirit/json_spirit_reader_template.h"
#include "fdbclient/json_spirit/json_spirit_writer_template.h"
#include "flow/UnitTest.h"

struct CrustaceanSchemaMember {
	CrustaceanKey name;
	const json_spirit::mValue* value;
};

struct CrustaceanSchemaWitness {
	std::string& errors;
	CrustaceanCoverage cover;
};

static_assert(json_spirit::obj_type == 0 && json_spirit::array_type == 1 && json_spirit::str_type == 2 &&
              json_spirit::bool_type == 3 && json_spirit::int_type == 4 && json_spirit::real_type == 5 &&
              json_spirit::null_type == 6);

extern "C" {
CrustaceanOutcome crustacean_schema_inspect(const CrustaceanSchemaWitness*,
                                            int32_t severity,
                                            const json_spirit::mValue* schema,
                                            const json_spirit::mValue* value,
                                            CrustaceanKey path,
                                            CrustaceanKey schemaPath);

int32_t crustacean_json_kind(const json_spirit::mValue* value) {
	return value->type();
}
void crustacean_json_members(const json_spirit::mValue* value, CrustaceanCollector<CrustaceanSchemaMember> found) {
	for (auto const& [name, member] : value->get_obj()) {
		found({ toCrustacean(StringRef(name)), &member });
	}
}
const json_spirit::mValue* crustacean_json_member(const json_spirit::mValue* value, CrustaceanKey name) {
	const auto& members = value->get_obj();
	const auto member = members.find(toRef(name).toString());
	return member == members.end() ? nullptr : &member->second;
}
CrustaceanOutcome crustacean_json_items(const json_spirit::mValue* value,
                                        CrustaceanCollector<const json_spirit::mValue*> found) {
	return attempted([&] {
		for (auto const& item : value->get_array()) {
			found(&item);
		}
	});
}
CrustaceanOutcome crustacean_json_text(const json_spirit::mValue* value, CrustaceanCollector<CrustaceanKey> found) {
	return attempted([&] { found(toCrustacean(StringRef(value->get_str()))); });
}
int32_t crustacean_json_equals(const json_spirit::mValue* value, const json_spirit::mValue* other) {
	return *value == *other;
}
void crustacean_json_written(const json_spirit::mValue* value, CrustaceanCollector<CrustaceanKey> found) {
	const std::string text = json_spirit::write_string(*value);
	found(toCrustacean(StringRef(text)));
}
void crustacean_schema_cover(const CrustaceanSchemaWitness* witness, CrustaceanKey path) {
	if (witness->cover) {
		witness->cover(toRef(path).toString(), true);
	}
}
void crustacean_schema_complain(const CrustaceanSchemaWitness* witness, CrustaceanKey text) {
	witness->errors += toRef(text).toString();
}
}

bool crustaceanMatchesSchema(json_spirit::mValue const& schema,
                             json_spirit::mValue const& value,
                             std::string& errors,
                             Severity severity,
                             CrustaceanCoverage cover,
                             std::string const& path,
                             std::string const& schemaPath) {
	const CrustaceanSchemaWitness witness = { errors, cover };
	const CrustaceanOutcome outcome = crustacean_schema_inspect(
	    &witness, severity, &schema, &value, toCrustacean(StringRef(path)), toCrustacean(StringRef(schemaPath)));
	demand(outcome);
	return outcome.value;
}

#ifdef CRUSTACEAN_SHADOW
static std::vector<std::string> coveredPaths;

void crustaceanCoverTwin(std::string const& path, bool covered) {
	coveredPaths.push_back(path);
}

namespace {
json_spirit::mValue unrelated() {
	switch (deterministicRandom()->randomInt(0, 6)) {
	case 0:
		return json_spirit::mObject();
	case 1:
		return json_spirit::mArray(deterministicRandom()->randomInt(0, 3), "text");
	case 2:
		return "text";
	case 3:
		return deterministicRandom()->coinflip();
	case 4:
		return deterministicRandom()->randomInt(0, 100);
	default:
		return json_spirit::mValue();
	}
}

json_spirit::mValue invented(json_spirit::mValue const& schema, double damage);

json_spirit::mValue inventedObject(json_spirit::mObject const& schema, double damage) {
	if (schema.count("$enum")) {
		return deterministicRandom()->randomChoice(schema.at("$enum").get_array());
	}
	json_spirit::mObject value;
	if (schema.count("$map")) {
		for (int i = deterministicRandom()->randomInt(0, 3); i > 0; i--) {
			value[format("entry%d", i)] = invented(schema.at("$map"), damage);
		}
		return value;
	}
	for (auto const& [name, member] : schema) {
		if (deterministicRandom()->random01() < 0.7) {
			value[deterministicRandom()->random01() < damage ? name + "x" : name] = invented(member, damage);
		}
	}
	return value;
}

json_spirit::mValue invented(json_spirit::mValue const& schema, double damage) {
	if (deterministicRandom()->random01() < damage) {
		return unrelated();
	}
	if (schema.type() == json_spirit::obj_type) {
		return inventedObject(schema.get_obj(), damage);
	}
	if (schema.type() == json_spirit::array_type) {
		json_spirit::mArray value;
		for (int i = schema.get_array().empty() ? 0 : deterministicRandom()->randomInt(0, 3); i > 0; i--) {
			value.push_back(invented(schema.get_array()[0], damage));
		}
		return value;
	}
	return schema;
}
} // namespace

TEST_CASE("Lcrustacean/management/schema") {
	json_spirit::mValue schema;
	json_spirit::read_string(JSONSchemas::statusSchema.toString(), schema);
	int permitted = 0;
	for (int i = 0; i < 400; i++) {
		const json_spirit::mValue value = invented(schema, i % 2 ? 0.0 : 0.02);
		std::string expectedErrors, actualErrors;
		coveredPaths.clear();
		const bool expected = crustaceanSchemaTwin(schema, value, expectedErrors, SevInfo, true, "", "");
		std::vector<std::string> expectedPaths;
		std::swap(expectedPaths, coveredPaths);
		const bool actual =
		    crustaceanMatchesSchema(schema, value, actualErrors, SevInfo, &crustaceanCoverTwin, "", "");
		ASSERT_EQ(expected, actual);
		ASSERT_EQ(expectedErrors, actualErrors);
		ASSERT(expectedPaths == coveredPaths);
		permitted += expected;
	}
	TraceEvent("CrustaceanSchemas").detail("Permitted", permitted);
	ASSERT(permitted >= 200 && permitted < 400);
	return Void();
}
#endif
