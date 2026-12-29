#pragma once
#include "CrustaceanWeb.h"
#include "fdbclient/BackupContainerFileSystem.h"

enum class CrustaceanVaultPurpose : int32_t { Data, Backup };

Reference<BackupContainerFileSystem> crustaceanOpenPlace(const std::string& url,
                                                         const Optional<std::string>& proxy,
                                                         const Optional<std::string>& keyFile,
                                                         CrustaceanVaultPurpose purpose);
Future<Void> crustaceanDemolishPlace(BackupContainerFileSystem* shelf, const std::string& path, int* deleted);
Future<std::vector<std::string>> crustaceanListPlaces(const std::string& url, const Optional<std::string>& proxy);
