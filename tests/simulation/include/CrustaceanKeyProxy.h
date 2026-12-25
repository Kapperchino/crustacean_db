#pragma once
#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbclient/FDBTypes.h"
#include "flow/flow.h"

Future<Void> crustaceanKeyProxy(const EncryptKeyProxyInterface&, EncryptionAtRestMode);
