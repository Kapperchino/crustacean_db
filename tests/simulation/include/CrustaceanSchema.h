#pragma once
#include "fdbclient/json_spirit/json_spirit_value.h"
#include "flow/Trace.h"

using CrustaceanCoverage = void (*)(std::string const& path, bool covered);

bool crustaceanMatchesSchema(json_spirit::mValue const& schema,
                             json_spirit::mValue const& value,
                             std::string& errors,
                             Severity severity,
                             CrustaceanCoverage cover,
                             std::string const& path,
                             std::string const& schemaPath);
void crustaceanCoverTwin(std::string const& path, bool covered = true);
bool crustaceanSchemaTwin(json_spirit::mValue const& schema,
                          json_spirit::mValue const& value,
                          std::string& errors,
                          Severity severity,
                          bool checkCoverage,
                          std::string path,
                          std::string schemaPath);
